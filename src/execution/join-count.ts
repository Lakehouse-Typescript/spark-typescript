import type { ColumnarBatch } from './columnar.js';
import type { JoinKey } from './hash-join.js';
import { cooperativeYield, cooperativeYieldDue } from './cooperative.js';
import { memoryEstimateBytes } from './memory-estimates.js';

export interface GroupedCounts {
  readonly keys: BigInt64Array<ArrayBuffer>;
  readonly counts: Float64Array<ArrayBuffer>;
}

interface CountMemory {
  value(key: JoinKey, bytes: number): void;
  adjust(bytes: number): void;
}

export async function buildJoinedCounts<T>(
  build: AsyncIterable<ColumnarBatch<T>>,
  key: (batch: ColumnarBatch<T>, row: number) => JoinKey | null,
  options: { signal?: AbortSignal | undefined; memory?: CountMemory | undefined },
): Promise<Map<JoinKey, number | bigint>> {
  const { signal, memory } = options;
  const counts = new Map<JoinKey, number | bigint>();
  memory?.adjust(memoryEstimateBytes.container);
  let work = 0;
  signal?.throwIfAborted();
  for await (const batch of build) {
    signal?.throwIfAborted();
    for (let row = 0; row < batch.rowCount; row++) {
      if (cooperativeYieldDue(signal, ++work)) await cooperativeYield(signal);
      const value = key(batch, row);
      if (value !== null) addJoinedCount(counts, value, 1, memory);
    }
  }
  signal?.throwIfAborted();
  return counts;
}

export async function fillSpilledJoinCounts<T>(
  build: AsyncIterable<ColumnarBatch<T>>,
  key: (batch: ColumnarBatch<T>, row: number) => JoinKey | null,
  add: (key: JoinKey, count: number) => void,
  signal?: AbortSignal,
): Promise<void> {
  let work = 0;
  signal?.throwIfAborted();
  for await (const batch of build) {
    signal?.throwIfAborted();
    for (let row = 0; row < batch.rowCount; row++) {
      if (cooperativeYieldDue(signal, ++work)) await cooperativeYield(signal);
      const value = key(batch, row);
      if (value !== null) add(value, 1);
    }
  }
  signal?.throwIfAborted();
}

/** Sum an integer from the probe side using the build-side multiplicity. */
export async function sumJoinedIntegerColumns<T>(
  probe: AsyncIterable<ColumnarBatch<T>>,
  key: (batch: ColumnarBatch<T>, row: number) => JoinKey | null,
  counts: Pick<ReadonlyMap<JoinKey, number | bigint>, 'get'>,
  readValue: (batch: ColumnarBatch<T>, row: number) => bigint | null | undefined,
  maxAbsoluteSum: bigint,
  signal?: AbortSignal,
): Promise<{ count: bigint; sum: bigint | null } | undefined> {
  let work = 0;
  let count = 0n;
  let sum: bigint | null = null;
  let absolute = 0n;
  signal?.throwIfAborted();
  for await (const batch of probe) {
    signal?.throwIfAborted();
    for (let row = 0; row < batch.rowCount; row++) {
      if (cooperativeYieldDue(signal, ++work)) await cooperativeYield(signal);
      const value = key(batch, row);
      const multiplicity = value === null ? undefined : counts.get(value);
      if (multiplicity !== undefined) {
        const copies = BigInt(multiplicity);
        count += copies;
        const amount = readValue(batch, row);
        if (amount === undefined) return;
        if (amount !== null) {
          const weighted = amount * copies;
          absolute += weighted < 0n ? -weighted : weighted;
          // Preserve the caller's overflow behavior when intermediate sums may overflow.
          if (absolute > maxAbsoluteSum) return;
          sum = (sum ?? 0n) + weighted;
        }
      }
    }
  }
  signal?.throwIfAborted();
  return { count, sum };
}

/** Count an equijoin directly from column batches without producing joined rows. */
export async function countJoinedColumns<T>(
  build: AsyncIterable<ColumnarBatch<T>>,
  probe: AsyncIterable<ColumnarBatch<T>>,
  buildKey: (batch: ColumnarBatch<T>, row: number) => JoinKey | null,
  probeKey: (batch: ColumnarBatch<T>, row: number) => JoinKey | null,
  options: { signal?: AbortSignal | undefined; memory?: CountMemory | undefined },
): Promise<bigint> {
  const { signal } = options;
  const counts = await buildJoinedCounts(build, buildKey, options);
  return countProbedColumns(probe, probeKey, counts, signal);
}

/** Count probe matches against an in-memory or spilled index. */
export async function countProbedColumns<T>(
  probe: AsyncIterable<ColumnarBatch<T>>,
  probeKey: (batch: ColumnarBatch<T>, row: number) => JoinKey | null,
  counts: Pick<ReadonlyMap<JoinKey, number | bigint>, 'get'>,
  signal?: AbortSignal,
): Promise<bigint> {
  let total = 0n;
  let work = 0;
  signal?.throwIfAborted();
  for await (const batch of probe) {
    signal?.throwIfAborted();
    for (let row = 0; row < batch.rowCount; row++) {
      if (cooperativeYieldDue(signal, ++work)) await cooperativeYield(signal);
      const key = probeKey(batch, row);
      const count = key === null ? undefined : counts.get(key);
      if (count !== undefined) total += BigInt(count);
    }
  }
  signal?.throwIfAborted();
  return total;
}

export function addJoinedCount(
  counts: Map<JoinKey, number | bigint>, key: JoinKey, amount: number,
  memory?: CountMemory,
): void {
  const previous = counts.get(key);
  if (previous === undefined) {
    memory?.value(key, memoryEstimateBytes.hashEntryKey);
    memory?.adjust(memoryEstimateBytes.hashEntryValue);
    counts.set(key, amount);
  } else if (typeof previous === 'number' && Number.isSafeInteger(previous + amount)) {
    counts.set(key, previous + amount);
  } else {
    counts.set(key, BigInt(previous) + BigInt(amount));
  }
}

/** Count qualifying non-null values by join key. A capped worker can decline the fast path. */
export async function countJoinColumns<T, Batch extends ColumnarBatch<T>>(
  batches: AsyncIterable<Batch> | Iterable<Batch>,
  keySlot: number, valueSlot: number,
  hash: (value: T) => JoinKey,
  bind: (batch: Batch) => (index: number) => boolean,
  requireValue: <V>(value: V | undefined, message: string) => V,
  options: { signal?: AbortSignal | undefined; memory?: CountMemory | undefined; maxKeys?: number },
): Promise<Map<JoinKey, number | bigint> | undefined> {
  const { signal, memory, maxKeys } = options;
  const counts = new Map<JoinKey, number | bigint>();
  memory?.adjust(memoryEstimateBytes.container);
  let work = 0;
  signal?.throwIfAborted();
  for await (const batch of batches) {
    const key = requireValue(batch.vectors[keySlot], 'Missing join key vector');
    const value = requireValue(batch.vectors[valueSlot], 'Missing count value vector');
    const accepts = bind(batch);
    for (let index = 0; index < batch.rowCount; index++) {
      if (cooperativeYieldDue(signal, ++work)) await cooperativeYield(signal);
      const group = key.get(index);
      if (group === null || value.get(index) === null || !accepts(index)) continue;
      addJoinedCount(counts, hash(group), 1, memory);
      if (maxKeys !== undefined && counts.size > maxKeys) return;
    }
  }
  return counts;
}

/** Decline lossy worker transfers before typed-array assignment can wrap a key. */
export function packJoinedCounts(
  groups: ReadonlyMap<JoinKey, number | bigint>,
): GroupedCounts | undefined {
  const keys = new BigInt64Array(groups.size);
  const counts = new Float64Array(groups.size);
  let index = 0;
  for (const [key, count] of groups) {
    if (typeof key === 'string' || (typeof key === 'number' && !Number.isSafeInteger(key)) ||
        typeof count !== 'number' || !Number.isSafeInteger(count)) return;
    const integer = BigInt(key);
    if (BigInt.asIntN(64, integer) !== integer) return;
    keys[index] = integer;
    counts[index++] = count;
  }
  return { keys, counts };
}
