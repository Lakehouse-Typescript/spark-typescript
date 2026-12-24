import type { ColumnarBatch } from '../columnar.js';
import type { JoinKey } from '../hash-join.js';
import type { MemoryReservation } from '../memory.js';
import { PartitionedCounts } from './partitioned-counts.js';
import { cooperativeYield, cooperativeYieldDue } from '../cooperative.js';
import { memoryEstimateBytes } from '../memory-estimates.js';
import { findSpillRuntime, type SpillPolicy } from './database.js';
import { openCountedJoinSpill } from './join.js';

/** Transfer accumulated counts on overflow so a build source only needs one scan. */
export async function withJoinedCountIndex<T, R>(
  build: () => AsyncIterable<ColumnarBatch<T>>,
  key: (batch: ColumnarBatch<T>, row: number) => JoinKey | null,
  options: {
    memory: Pick<MemoryReservation<JoinKey>, 'value' | 'adjust' | 'release'> | undefined;
    policy: SpillPolicy<T>;
    canSpill(error: unknown): boolean;
    signal: AbortSignal | undefined;
  },
  use: (counts: Pick<ReadonlyMap<JoinKey, number | bigint>, 'get'>) => Promise<R>,
): Promise<R> {
  const { memory, policy, signal } = options;
  let spill: ReturnType<typeof openCountedJoinSpill<T>> | undefined;
  const available = memory && policy.workingMemory(signal)?.availableBytes;
  const counts = new PartitionedCounts(memory, available !== undefined && available >= 8 * 1024 * 1024);
  const empty: readonly T[] = [];
  let work = 0;
  async function transfer(error: unknown) {
    if (!options.canSpill(error) || !findSpillRuntime()) throw error;
    memory?.release();
    const store = spill = openCountedJoinSpill(policy, signal);
    for (const [value, copies] of counts) {
      if (cooperativeYieldDue(signal, ++work)) await cooperativeYield(signal);
      store.addRepeated(value, empty, Number(copies));
    }
    counts.clear();
    return store;
  }
  try {
    signal?.throwIfAborted();
    try {
      memory?.adjust(memoryEstimateBytes.container);
    } catch (error) {
      spill = await transfer(error);
    }
    for await (const batch of build()) {
      signal?.throwIfAborted();
      for (let row = 0; row < batch.rowCount; row++) {
        if (cooperativeYieldDue(signal, ++work)) await cooperativeYield(signal);
        const value = key(batch, row);
        if (value === null) continue;
        if (!spill) {
          try {
            counts.add(value);
            continue;
          } catch (error) {
            spill = await transfer(error);
          }
        }
        spill.addRepeated(value, empty, 1);
      }
    }
    signal?.throwIfAborted();
    const store = spill;
    if (!store) return await use(counts);
    store.seal(false);
    return await use({ get: value => store.count(value) });
  } finally {
    spill?.close();
    memory?.release();
  }
}
