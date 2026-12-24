import { DenseJoinIndex } from './dense-join-index.js';
import { forEachRow, type RowBatch } from '../batches.js';
import type { ColumnVector } from '../columnar.js';
import { cooperativeYield, cooperativeYieldDue } from '../cooperative.js';
import type { JoinBucket, JoinEntry, JoinKey, JoinProbe } from '../hash-join.js';
import type { MemoryReservation } from '../memory.js';
import { memoryEstimateBytes } from '../memory-estimates.js';
import { findSpillRuntime, type SpillPolicy } from './database.js';
import { openCountedJoinSpill, openJoinSpill } from './join.js';

type Row<T> = readonly T[];
type Rows<T> = AsyncIterable<Row<T>, unknown, unknown>;
type Store<T> = ReturnType<typeof openJoinSpill<T>> & {
  addRepeated?(key: JoinKey | null, row: Row<T>, count: number): void;
};

export interface PreparedJoinSpill<T> {
  readonly spill: Store<T>;
  readonly built: number;
}

interface BuildOptions<T> {
  rows(): Rows<T>;
  batches: AsyncIterable<RowBatch<Row<T>>, unknown, unknown> | undefined;
  columnBatches?: AsyncIterable<{
    readonly rowCount: number;
    readonly vectors: readonly ColumnVector<T>[];
  }> | undefined;
  columnKey?:
    ((vectors: readonly ColumnVector<T>[], row: number) => JoinKey | null) |
    undefined;
  /** Materialize only the build key slots needed by runtime filters. */
  columnRow?: ((vectors: readonly ColumnVector<T>[], row: number) => Row<T>) | undefined;
  key: ((row: Row<T>) => JoinKey | null) | undefined;
  keepBuild: boolean;
  denseKeys?: boolean;
  /** The match function reads only probe values and needs no build payload. */
  countBuildKeys?: boolean;
  /** Semi and anti joins only need to know whether a key exists. */
  deduplicateBuildKeys?: boolean;
  memory: MemoryReservation<T> | undefined;
  keyBytes(key: JoinKey | null): number;
  canSpill(error: unknown): boolean;
  policy: SpillPolicy<T>;
}

function openStore<T>(
  options: BuildOptions<T> | DiskJoin<T>, signal?: AbortSignal,
) {
  return options.countBuildKeys && !options.keepBuild
    ? openCountedJoinSpill(
      options.policy, signal, Boolean(options.deduplicateBuildKeys),
    )
    : openJoinSpill(options.policy, signal, options.keepBuild);
}

type BuildResult<T, Index> =
  | { kind: 'memory'; all: JoinEntry<T>[]; index: Index }
  | ({ kind: 'spill' } & PreparedJoinSpill<T>);

export function buildJoinIndex<T>(
  options: BuildOptions<T> & { denseKeys?: false }, signal?: AbortSignal,
): Promise<BuildResult<T, Map<JoinKey, JoinBucket<T>>>>;
export function buildJoinIndex<T>(
  options: BuildOptions<T>, signal?: AbortSignal,
): Promise<BuildResult<T, ReadonlyMap<JoinKey, JoinBucket<T>>>>;
export async function buildJoinIndex<T>(options: BuildOptions<T>, signal?: AbortSignal) {
  const { key, keepBuild, memory } = options;
  const all: JoinEntry<T>[] = [];
  const dense = options.denseKeys && key && !options.countBuildKeys
    ? new DenseJoinIndex<T>() : undefined;
  const index = dense ?? new Map<JoinKey, JoinBucket<T>>();
  let spill: Store<T> | undefined;
  let built = 0;
  const empty: Row<T> = [];
  let work = 0;
  function transfer(store: Store<T>) {
    if (keepBuild) {
      for (const entry of all) store.add(entry.key ?? null, entry.row);
    } else {
      for (const [hash, bucket] of index) {
        if (Array.isArray(bucket)) {
          for (const entry of bucket) store.add(hash, entry.row);
        } else {
          const count = bucket.multiplicity ?? 1;
          if (store.addRepeated) store.addRepeated(hash, bucket.row, count);
          else for (let copy = 0; copy < count; copy++) {
            signal?.throwIfAborted();
            store.add(hash, bucket.row);
          }
        }
      }
    }
    all.length = 0;
    index.clear();
  }
  function addKey(row: Row<T>, hash: JoinKey | null) {
    signal?.throwIfAborted();
    if (key && hash === null && !keepBuild) return;
    if (options.countBuildKeys && !keepBuild && hash !== null && !spill) {
      const existing = index.get(hash);
      if (existing && !Array.isArray(existing)) {
        if (!options.deduplicateBuildKeys) {
          const count = (existing.multiplicity ?? 1) + 1;
          if (!Number.isSafeInteger(count)) throw new RangeError('Join multiplicity exceeds safe integer range');
          existing.multiplicity = count;
        }
        built++;
        return;
      }
    }
    if (!spill && memory) {
      try {
        const { joinResultRow, mapEntryKey, rowReference } = memoryEstimateBytes;
        // Direct slots derive the key from the offset. Allow space for array growth.
        memory.row(row, dense?.appends(hash)
          ? joinResultRow - mapEntryKey + 2 * rowReference + (keepBuild ? options.keyBytes(hash) : 0)
          : joinResultRow + options.keyBytes(hash));
      } catch (error) {
        if (!key || !options.canSpill(error) || !findSpillRuntime()) throw error;
        memory.release();
        spill = openStore(options, signal);
        transfer(spill);
      }
    }
    built++;
    if (spill) {
      spill.add(hash, row);
      return;
    }
    const entry: JoinEntry<T> = keepBuild ? { row, key: hash }
      : options.countBuildKeys ? { row, multiplicity: 1 } : { row };
    if (keepBuild || !key) all.push(entry);
    if (hash === null) return;
    const bucket = index.get(hash);
    if (!bucket) index.set(hash, entry);
    else if (Array.isArray(bucket)) bucket.push(entry);
    else index.set(hash, [bucket, entry]);
  }
  function add(row: Row<T>) {
    addKey(row, key ? key(row) : null);
  }
  try {
    signal?.throwIfAborted();
    if (
      options.countBuildKeys && !keepBuild &&
      options.columnBatches && options.columnKey
    ) {
      for await (const batch of options.columnBatches) {
        for (let row = 0; row < batch.rowCount; row++) {
          if (cooperativeYieldDue(signal, ++work)) {
            await cooperativeYield(signal);
          }
          const hash = options.columnKey(batch.vectors, row);
          if (hash === null) continue;
          const sample = options.columnRow;
          addKey(sample && !spill && !index.has(hash) ? sample(batch.vectors, row) : empty, hash);
        }
      }
    } else {
      await forEachRow(options.rows, options.batches, add, signal);
    }
    signal?.throwIfAborted();
  } catch (error) {
    spill?.close();
    throw error;
  }
  if (spill) return { kind: 'spill' as const, spill, built };
  return { kind: 'memory' as const, all, index };
}

interface DiskJoin<T> extends JoinProbe<T> {
  policy: SpillPolicy<T>;
  build(): Rows<T>;
  probe(): Rows<T>;
  buildKey(row: Row<T>): JoinKey | null;
  probeKey(row: Row<T>): JoinKey | null;
  keepBuild: boolean;
  /** The match function reads only probe values and needs no build payload. */
  countBuildKeys?: boolean;
  /** Semi and anti joins only need to know whether a key exists. */
  deduplicateBuildKeys?: boolean;
  keepProbe: boolean;
  unmatchedBuild(row: Row<T>): Row<T>;
}

export async function* executeSpilledJoin<T>(
  options: DiskJoin<T>,
  signal?: AbortSignal,
  prepared?: PreparedJoinSpill<T>,
): AsyncGenerator<Row<T>, void, unknown> {
  const { mode, keepBuild, keepProbe, match, comparison } = options;
  const spill = prepared?.spill ?? openStore(options, signal);
  let work = 0;
  try {
    signal?.throwIfAborted();
    let built = prepared?.built ?? 0;
    if (!prepared) {
      for await (const row of options.build()) {
        if (cooperativeYieldDue(signal, ++work)) await cooperativeYield(signal);
        const key = options.buildKey(row);
        if (key === null && !keepBuild) continue;
        spill.add(key, row);
        built++;
      }
    }
    spill.seal(keepBuild);
    if (built || keepProbe || mode === 'anti') {
      for await (const row of options.probe()) {
        if (cooperativeYieldDue(signal, ++work)) await cooperativeYield(signal);
        const key = options.probeKey(row);
        let found = false;
        if (key !== null) {
          for (const entry of spill.candidates(key)) {
            if (cooperativeYieldDue(signal, ++work)) await cooperativeYield(signal);
            comparison?.(signal);
            const output = match(row, entry);
            if (output === undefined) continue;
            found = true;
            if (keepBuild) spill.mark(entry.id);
            if (mode !== 'anti') yield output;
            if (mode !== 'pairs') break;
          }
        }
        if (!found) {
          if (mode === 'anti') yield options.project(row);
          else if (mode === 'pairs' && keepProbe) {
            const output = options.unmatchedProbe(row);
            if (output !== undefined) yield output;
          }
        }
      }
    }
    if (keepBuild) {
      for (const entry of spill.unmatched()) {
        if (cooperativeYieldDue(signal, ++work)) await cooperativeYield(signal);
        yield options.unmatchedBuild(entry.row);
      }
    }
  } finally {
    spill.close();
  }
}
