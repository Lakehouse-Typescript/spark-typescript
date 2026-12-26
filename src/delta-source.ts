import { createHash } from 'node:crypto';
import { openTable } from 'delta-typescript';
import { deltaSource } from 'delta-typescript/sql';
import type { SqlValue, TableProvider } from 'spark-sql';
import type { SparkContext } from './context.js';
import type { DeltaFilter, DeltaPartition } from './delta-partition.js';
import { invalidArgument } from './errors.js';
import { connectorBatches } from './execution/file-blocks.js';
import { INTERNAL_FACTORY_TOKEN } from './internal.js';

type Table = Awaited<ReturnType<typeof openTable>>;
type Predicate = Parameters<ReturnType<typeof deltaSource>['scan']>[0]['where'];

// Runtime callbacks stay on the driver. An OR must retain every branch.
function portable(where: Predicate): DeltaFilter | undefined {
  if (!where || where.op === 'runtime') return;
  if ('predicates' in where) {
    const predicates = where.predicates.flatMap(child => portable(child) ?? []);
    if (!predicates.length || (where.op === 'or' && predicates.length !== where.predicates.length)) return;
    return {op: where.op, predicates};
  }
  return where;
}

// Parquet checkpoints can expose the same log integers as bigints and return
// object fields in a different order. Preserve array order and large integers.
function snapshotValue(_key: string, value: unknown): unknown {
  if (typeof value === 'bigint') {
    const number = Number(value);
    return Number.isSafeInteger(number) ? number : value.toString();
  }
  if (!value || typeof value !== 'object' || Array.isArray(value)) return value;
  return Object.fromEntries(Object.entries(value).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0));
}

function digest(table: Table, files: ReturnType<Table['files']>) {
  const hash = createHash('sha256');
  const metadata = table.metadata;
  hash.update(JSON.stringify([table.version, table.protocol, metadata], snapshotValue));
  // Parsed statistics and partitions are checkpoint-only copies. Compare the
  // original partition values and any JSON statistics retained by this policy.
  const structured = metadata.configuration['delta.checkpoint.writeStatsAsStruct']?.toLowerCase() === 'true';
  const omitStats = metadata.configuration['delta.checkpoint.writeStatsAsJson']?.toLowerCase() === 'false';
  for (const file of files) {
    // Checkpoints materialize an absent deletion vector offset as null.
    // Keep null partition values and explicit offsets (including zero) intact.
    const vector = file.deletionVector;
    const entry = {
      ...file,
      ...(structured && {partitionValues_parsed: undefined, stats_parsed: undefined}),
      ...(omitStats && {stats: undefined}),
      ...(vector?.offset === null && {deletionVector: {...vector, offset: undefined}}),
    };
    hash.update(JSON.stringify(entry, snapshotValue));
  }
  return hash.digest('hex');
}

export function workerDeltaSource(
  context: SparkContext, table: Table, name: string, signal: AbortSignal, batchSize = 4096,
): TableProvider {
  const provider = deltaSource(table, {batchSize});
  return {
    ...provider,
    async *scan(request) {
      const active = request.signal ? AbortSignal.any([signal, request.signal]) : signal;
      active.throwIfAborted();
      const files = table.files();
      if (!files.length) return;
      const size = Math.min(files.length, context.defaultParallelism);
      const columns = request.columns.map(column => column.name);
      const where = portable(request.where);
      const partitions = context._createRDD<SqlValue[]>(
        INTERNAL_FACTORY_TOKEN, 'DeltaFileRDD', size, [],
        () => { throw invalidArgument('Delta worker scan requires a remote context'); },
        async outputPartitionId => {
          const start = Math.floor(outputPartitionId * files.length / size);
          const end = Math.floor((outputPartitionId + 1) * files.length / size);
          const source: DeltaPartition = {
            kind: 'delta', outputPartitionId, table: name, version: table.version, start, end,
            digest: digest(table, files.slice(start, end)), columns, batchSize, ...(where && {where}),
          };
          return {source, operations: []};
        },
      );
      yield* connectorBatches(partitions, request.columns.length, batchSize, active);
    },
  };
}

export async function* scanDeltaPartition(
  source: DeltaPartition, roots: ReadonlyMap<string, string>, signal: AbortSignal,
): AsyncGenerator<SqlValue[]> {
  const root = roots.get(source.table);
  if (!root) throw invalidArgument('Unknown worker Delta table: ' + source.table);
  signal.throwIfAborted();
  const table = await openTable(root, {version: source.version});
  signal.throwIfAborted();
  const files = table.files().slice(source.start, source.end);
  if (files.length !== source.end - source.start || digest(table, files) !== source.digest) {
    throw invalidArgument('Worker Delta files differ from driver snapshot');
  }
  const reader: Table & {selectFiles?: (paths: string[]) => Pick<Table, 'schema' | 'scan' | 'scanColumnar'>} = table;
  if (typeof reader.selectFiles !== 'function') {
    throw invalidArgument('Worker Delta reads require delta-typescript with selectFiles');
  }
  const view = reader.selectFiles(files.map(file => file.path));
  const provider = deltaSource(view, {batchSize: source.batchSize});
  const columns = source.columns.map(name => ({name}));
  for await (const batch of provider.scan({columns, where: source.where, signal})) {
    for (let i = 0; i < batch.rowCount; i++) yield batch.vectors.map(vector => vector.get(i));
  }
}
