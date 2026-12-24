import { invalidArgument } from '../errors.js';
import type { RemoteRDDPlan } from '../remote.js';
import type { RDD } from '../rdd.js';

function blockReads(plan: RemoteRDDPlan) {
  const source = plan.source;
  if (source.kind !== 'shuffle' || source.numPartitions !== 1) throw invalidArgument('Expected a single file scan reducer');
  const reads: ((partition: number) => RemoteRDDPlan)[] = [];
  for (const output of source.mapOutputs) {
    const blocks = output.blockCounts?.[0] ?? 1;
    for (let index = 0; index < blocks; index++) {
      reads.push(outputPartitionId => ({
        source: {
          kind: 'union', outputPartitionId, parentPartitionId: 0,
          parent: { source: { ...source, mapOutputs: [output], readChunk: index }, operations: [] },
        },
        operations: [],
      }));
    }
  }
  return reads;
}

// Partition responses stay bounded by the shuffle block size even for very large files.
export async function* fileRows<T>(partitions: RDD<T>, signal: AbortSignal) {
  const { context } = partitions;
  for await (const block of context.iteratePartitionBatches(
    partitions.repartition(1), { signal }, undefined, context.defaultParallelism, blockReads,
  )) yield* block;
}

/** Preserve the row count for zero-column projections such as COUNT(*). */
export async function* connectorBatches<T>(
  partitions: RDD<T[]>, width: number, batchSize: number, signal: AbortSignal,
) {
  const batch = (rows: T[][]) => ({
    rowCount: rows.length,
    vectors: Array.from({length: width}, (_, slot) => ({get: (i: number) => rows[i]![slot]!})),
  });
  let rows: T[][] = [];
  for await (const row of fileRows(partitions, signal)) {
    signal.throwIfAborted();
    if (row.length !== width) throw invalidArgument('Worker row does not match projected column count');
    rows.push(row);
    if (rows.length === batchSize) {
      yield batch(rows);
      rows = [];
    }
  }
  if (rows.length) yield batch(rows);
}
