import {
  icebergStorageColumnType, storageTimeUnitNanoseconds, type StorageTimeUnit,
} from './execution/storage-schema.js';
import { createHash } from 'node:crypto';
import type { SparkContext } from './context.js';
import type { LancePartition } from './lance-partition.js';
import { INTERNAL_FACTORY_TOKEN } from './internal.js';
import { connectorBatches } from './execution/file-blocks.js';
import { fileURLToPath } from 'node:url';
import { LanceDataset } from 'lance-typescript';
import { NodeLanceStorage } from 'lance-typescript/node';
import type { Column, ScanPredicate, SqlValue, TableProvider } from 'spark-sql';
import type { LanceReadOptions } from './sql.js';
import { invalidArgument } from './errors.js';
import { arrowTimestampTicks } from './lance-arrow.js';

type Field = LanceDataset['schema'][number];
type Decode = (value: unknown) => SqlValue;
type Codec = { type: Column['type']; decode: Decode };
function storageCodec(type: string, decode: Decode): Codec {
  const columnType = icebergStorageColumnType(type);
  if (!columnType) throw invalidArgument('Unsupported storage type: ' + type);
  return { type: columnType, decode };
}

function codec(type: string): Codec {
  const list = /^fixed_size_list:(.+):\d+$/.exec(type);
  if (list) {
    const item = codec(list[1]!).decode;
    return { type: 'list', decode: value => ({
      kind: 'list', elements: Array.from(value as Iterable<unknown>, x => x == null ? null : item(x)),
    }) };
  }
  if (/^(?:u?int(?:8|16)|int32)$/.test(type)) return storageCodec('int', Number);
  if (type === 'uint32' || type === 'int64') return storageCodec('long', x => BigInt(x as bigint | number));
  if (type === 'uint64') return { type: 'decimal', decode: x => ({kind: 'decimal', coefficient: x as bigint, scale: 0}) };
  if (['float', 'double', 'halffloat'].includes(type)) return storageCodec('double', Number);
  if (['string', 'large_string', 'json'].includes(type)) return storageCodec('string', String);
  if (type === 'bool') return storageCodec('boolean', Boolean);
  if (type === 'null') return { type: 'unknown', decode: () => null };
  if (type === 'binary' || type === 'large_binary' || type.startsWith('fixed_size_binary:')) {
    return storageCodec('binary', x => ({kind: 'binary', bytes: x as Uint8Array}));
  }
  if (type === 'date32:day' || type === 'date64:ms') {
    return { type: 'date', decode: x => ({kind: 'date', day: Math.floor(Number(x) / 86400000)}) };
  }
  const time = /^time(?:32|64):(s|ms|us|ns)$/.exec(type);
  if (time) {
    const factor = storageTimeUnitNanoseconds[time[1] as StorageTimeUnit];
    return { type: 'time', decode: x => {
      const nanos = BigInt(x as bigint | number) * factor;
      if (nanos % 1000n) throw invalidArgument('Lance time exceeds SQL microsecond precision');
      return {kind: 'time', microseconds: nanos / 1000n};
    } };
  }
  const timestamp = /^timestamp:(s|ms|us|ns)(?::(.*))?$/.exec(type);
  if (timestamp) {
    const withTimeZone = Boolean(timestamp[2] && timestamp[2] !== '-');
    const factor = storageTimeUnitNanoseconds[timestamp[1] as StorageTimeUnit];
    return { type: withTimeZone ? 'timestamptz' : 'timestamp', decode: x => ({
      kind: 'timestamp', epochNanoseconds: (x as bigint) * factor, withTimeZone,
    }) };
  }
  const decimal = /^decimal:(\d+):\d+:(\d+)$/.exec(type);
  if (decimal) {
    const scale = Number(decimal[2]);
    return { type: 'decimal', decode: value => {
      const words = value as Uint32Array;
      let coefficient = 0n;
      for (let i = words.length - 1; i >= 0; i--) coefficient = (coefficient << 32n) | BigInt(words[i]! >>> 0);
      return {kind: 'decimal', coefficient: BigInt.asIntN(Number(decimal[1]), coefficient), scale};
    } };
  }
  return { type: 'unknown', decode: () => { throw invalidArgument('Unsupported Lance field type: ' + type); } };
}

function pushed(where: ScanPredicate | undefined, fields: ReadonlyMap<string, Field>): LancePartition['predicate'] {
  if (!where) return;
  if (where.op === 'and') {
    for (const term of where.predicates) {
      const predicate = pushed(term, fields);
      if (predicate) return predicate;
    }
    return;
  }
  if (!('value' in where) || where.op === 'neq' || where.column.length !== 1) return;
  const field = fields.get(where.column[0]!);
  if (!field) return;
  const {logicalType, id: fieldId} = field;
  const {op: operator, value} = where;
  if (logicalType === 'int32' && typeof value === 'number' && Number.isInteger(value) &&
      value >= -2147483648 && value <= 2147483647) return {fieldId, operator, value};
  if (logicalType === 'int64' && (typeof value === 'bigint' || typeof value === 'number' && Number.isSafeInteger(value))) {
    const id = BigInt(value);
    if (BigInt.asIntN(64, id) === id) return {fieldId, operator, value: id};
  }
  if (operator === 'eq' && logicalType === 'string' && typeof value === 'string') return {fieldId, operator, value};
  return undefined;
}

// Versions can diverge across replicas while retaining the same data files.
function fragmentDigest(dataset: LanceDataset, fragment: LanceDataset['manifest']['fragments'][number]) {
  return createHash('sha256').update(JSON.stringify(
    [dataset.manifest.fields, fragment],
    (_, value) => typeof value === 'bigint' ? String(value) :
      value instanceof Map ? [...value] :
      value instanceof Uint8Array ? Buffer.from(value).toString('base64') : value,
  )).digest('hex');
}

export async function lanceSource(path: string, options: LanceReadOptions, signal: AbortSignal, context: SparkContext) {
  const {versionAsOf, branch, tag, batchSize = 4096} = options;
  const storage = new NodeLanceStorage(path.startsWith('file:') ? fileURLToPath(path) : path);
  const dataset = await LanceDataset.open(storage, {
    signal, ...(versionAsOf !== undefined && {version: BigInt(versionAsOf)}),
    ...(branch !== undefined && {branch}), ...(tag !== undefined && {tag}),
  });
  const fields = dataset.schema.filter(field => field.parentId === -1);
  const names = new Map(fields.map(field => [field.name, field]));
  const provider: TableProvider & { supportsPredicatePushdown: true; exactColumnPredicates: false } = {
    columns: fields.map(({name, logicalType, nullable}) => ({name, type: codec(logicalType).type, nullable})),
    supportsPredicatePushdown: true,
    exactColumnPredicates: false,
    async *scan(request) {
      const active = request.signal ? AbortSignal.any([signal, request.signal]) : signal;
      active.throwIfAborted();
      const selected = request.columns.map(({name}) => {
        const field = names.get(name);
        if (!field) throw invalidArgument('Unknown Lance column: ' + name);
        return {field, ...codec(field.logicalType)};
      });
      if (!selected.length) {
        let remaining = await dataset.countRows({signal: active});
        while (remaining > 0n) {
          active.throwIfAborted();
          const rowCount = Number(remaining > BigInt(batchSize) ? BigInt(batchSize) : remaining);
          yield {rowCount, vectors: []};
          remaining -= BigInt(rowCount);
        }
        return;
      }
      const predicate = pushed(request.where, names);
      const name = options.workerDataset;
      if (!name) {
        yield* batchesFrom(dataset, selected, batchSize, active, predicate);
        return;
      }
      const fragments = dataset.manifest.fragments;
      if (!fragments.length) return;
      const columns = selected.map(({field}) => field.name);
      const partitions = context._createRDD<SqlValue[]>(
        INTERNAL_FACTORY_TOKEN, 'LanceFragmentRDD', fragments.length, [],
        () => { throw invalidArgument('Lance worker scan requires a remote context'); },
        async outputPartitionId => {
          const fragment = fragments[outputPartitionId]!;
          const source: LancePartition = {
            kind: 'lance', dataset: name, version: dataset.version, outputPartitionId,
            fragmentId: fragment.id, digest: fragmentDigest(dataset, fragment), columns, batchSize,
            ...(branch !== undefined && {branch}), ...(predicate && {predicate}),
          };
          return {source, operations: []};
        },
      );
      yield* connectorBatches(partitions, request.columns.length, batchSize, active);
    },
  };
  return {provider, count: () => dataset.countRows({signal})};
}

type FragmentReader = LanceDataset & {
  scanFragmentBatches?: (
    fragmentId: bigint, ...args: Parameters<LanceDataset['scanBatches']>
  ) => ReturnType<LanceDataset['scanBatches']>;
};

async function* batchesFrom(
  dataset: FragmentReader, selected: readonly ({field: Field} & ReturnType<typeof codec>)[],
  batchSize: number, active: AbortSignal, predicate: LancePartition['predicate'], fragmentId?: bigint,
) {
  const ids = selected.map(({field}) => field.id);
  const options = {batchSize, signal: active, ...(predicate && {predicate})};
  let batches: ReturnType<LanceDataset['scanBatches']>;
  if (fragmentId === undefined) {
    batches = dataset.scanBatches(ids, options);
  } else {
    if (typeof dataset.scanFragmentBatches !== 'function') {
      throw invalidArgument('Worker Lance reads require lance-typescript with scanFragmentBatches');
    }
    batches = dataset.scanFragmentBatches(fragmentId, ids, options);
  }
  for await (const batch of batches) {
    active.throwIfAborted();
    const vectors = selected.map(({field, decode}) => {
      const vector = batch.getChild(field.name);
      if (!vector) throw invalidArgument('Missing Lance column: ' + field.name);
      const timestamp = field.logicalType.startsWith('timestamp:');
      return { get(row: number): SqlValue {
        if (!vector.isValid(row)) return null;
        // Arrow's timestamp getter rounds to milliseconds. Read the original integer ticks.
        return decode(timestamp ? arrowTimestampTicks(vector.data, row) : vector.get(row));
      } };
    });
    yield {rowCount: batch.numRows, vectors};
  }
}

export async function* scanLancePartition(
  source: LancePartition, roots: ReadonlyMap<string, string>, signal: AbortSignal,
) {
  const root = roots.get(source.dataset);
  if (!root) throw invalidArgument('Unknown worker Lance dataset: ' + source.dataset);
  const dataset = await LanceDataset.open(new NodeLanceStorage(root), {
    version: source.version, signal, ...(source.branch !== undefined && {branch: source.branch}),
  });
  const fragment = dataset.manifest.fragments.find(item => item.id === source.fragmentId);
  if (!fragment || fragmentDigest(dataset, fragment) !== source.digest) {
    throw invalidArgument('Worker Lance fragment differs from driver snapshot');
  }
  const selected = source.columns.map(name => {
    const field = dataset.schema.find(item => item.parentId === -1 && item.name === name);
    if (!field) throw invalidArgument('Unknown Lance column: ' + name);
    return {field, ...codec(field.logicalType)};
  });
  for await (const batch of batchesFrom(dataset, selected, source.batchSize, signal, source.predicate, fragment.id)) {
    for (let i = 0; i < batch.rowCount; i++) yield batch.vectors.map(vector => vector.get(i));
  }
}
