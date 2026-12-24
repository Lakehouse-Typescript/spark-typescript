import type { RemoteRDDPlan, RemoteShuffleMapOutput, RemoteShuffleRDDSource } from '../remote.js';
import type { PartitionJoinMode } from './partition-plan.js';

// Keep statistics on the driver. Reduce requests only need block addresses and counts.
export const shuffleBytes = new WeakMap<RemoteShuffleMapOutput, readonly number[]>();

type Side = 'left' | 'right';
interface Slice {
  partition: number;
  side?: Side;
  start?: number;
  end?: number;
}

function sizes(input: RemoteShuffleRDDSource): number[] | undefined {
  const totals = Array<number>(input.numPartitions).fill(0);
  for (const output of input.mapOutputs) {
    const bytes = shuffleBytes.get(output);
    if (!bytes) return;
    for (let i = 0; i < bytes.length; i++) totals[i] = totals[i]! + bytes[i]!;
  }
  return totals;
}

function split(
  input: RemoteShuffleRDDSource, partition: number, side: Side, target: number,
): Slice[] {
  const slices: Slice[] = [];
  let start = 0;
  let size = 0;
  for (const [i, output] of input.mapOutputs.entries()) {
    const bytes = shuffleBytes.get(output)![partition]!;
    if (size && bytes && size + bytes > target) {
      slices.push({ partition, side, start, end: i });
      start = i;
      size = 0;
    }
    size += bytes;
  }
  slices.push({ partition, side, start, end: input.mapOutputs.length });
  return slices;
}

/** Plan only SQL result tasks. Parent shuffle partition IDs remain stable for retries. */
export function adaptiveShuffleReads(plan: RemoteRDDPlan, mode: PartitionJoinMode, target: number) {
  const { source } = plan;
  if (source.kind !== 'cogroup') return;
  const left = sizes(source.left);
  const right = sizes(source.right);
  if (!left || !right) return;
  const reads: Slice[][] = [];
  let pending: Slice[] = [];
  let pendingBytes = 0;
  const flush = () => {
    if (pending.length) reads.push(pending);
    pending = [];
    pendingBytes = 0;
  };
  for (let partition = 0; partition < source.numPartitions; partition++) {
    const a = left[partition]!;
    const b = right[partition]!;
    if (!a && !b) continue;
    // Replicating the preserved side would duplicate unmatched rows.
    const side = a >= b ? 'left' : 'right';
    const allowed = mode === 'inner' ||
      (side === 'left' && (mode === 'left' || mode === 'semi' || mode === 'anti')) ||
      (side === 'right' && mode === 'right');
    const repeated = Math.min(a, b);
    if (allowed && Math.max(a, b) > target * 2 && repeated <= target / 2) {
      flush();
      for (const slice of split(source[side], partition, side, target - repeated)) reads.push([slice]);
      continue;
    }
    if (pendingBytes + a + b > target || pending.length >= 32) flush();
    pending.push({ partition });
    pendingBytes += a + b;
  }
  flush();
  return reads.map(slices => (outputPartitionId: number): RemoteRDDPlan => ({
    source: {
      kind: 'coalesce',
      outputPartitionId,
      parentPartitionIds: slices.map(slice => slice.partition),
      parents: slices.map(({ partition, side, start, end }) => {
        // Resolve map outputs on every attempt in case a lost worker was replaced.
        const read = (name: Side): RemoteShuffleRDDSource => ({
          ...source[name], reducePartitionId: partition,
          ...(side === name && { mapOutputs: source[name].mapOutputs.slice(start, end) }),
        });
        return {
          source: {
            ...source, reducePartitionId: partition, left: read('left'), right: read('right'),
          },
          operations: [],
        };
      }),
    },
    operations: plan.operations,
  }));
}
