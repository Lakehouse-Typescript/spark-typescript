import { batchValues, forEachRow, type RowBatch } from '../batches.js';
import { cooperativeYield, cooperativeYieldInterval } from '../cooperative.js';
import { memoryEstimateBytes } from '../memory-estimates.js';
import type { MemoryReservation as Reservation } from '../memory.js';
import { rankingHeap as createRankingHeap, sortInterruptibly, type RankedRow as Ranked } from '../ranking.js';
import { findSpillRuntime, type SpillPolicy } from './database.js';
import { openSortSpill as openStore } from './sort.js';

export interface OrderedRow<T> {
  readonly row: readonly T[];
  readonly keys: readonly T[];
}

export interface SortPolicy<T, Key> {
  spill: SpillPolicy<T>;
  compareOrder(left: readonly T[], right: readonly T[], order: readonly Key[]): number;
  rowBytes(row: readonly T[]): number;
  isMemoryLimit(error: unknown): boolean;
}

export function createSorter<T, Key>(policy: SortPolicy<T, Key>) {
  type Row = readonly T[];
  type RankedRow = Ranked<T>;
  type MemoryReservation = Reservation<T>;
  type CompareRows = (left: RankedRow, right: RankedRow) => number;
  const { compareOrder, rowBytes, spill } = policy;
  const openSortSpill = (signal?: AbortSignal) => openStore(spill, signal);
  function requireValue<V>(value: V | undefined, message: string): V {
    if (value === undefined) throw spill.error('INTERNAL_ERROR', message);
    return value;
  }

  function rankedBytes({ row, keys }: RankedRow): number {
    return rowBytes(row) + rowBytes(keys) + memoryEstimateBytes.rankedEntry;
  }

  async function* mergeSortRuns(
    store: ReturnType<typeof openSortSpill>,
    ids: readonly number[],
    compareRows: CompareRows,
    memory: MemoryReservation | undefined,
    signal: AbortSignal | undefined,
  ): AsyncGenerator<RankedRow> {
    const readers = ids.map((id) => store.rows(id));
    type Head = { entry: RankedRow; reader: number };
    const heads: Head[] = [];
    const head = (index: number) => requireValue(heads[index], 'Missing sort head');
    function siftDown(index: number) {
      const current = head(index);
      while (index * 2 + 1 < heads.length) {
        let child = index * 2 + 1;
        if (child + 1 < heads.length &&
            compareRows(head(child + 1).entry, head(child).entry) < 0) {
          child++;
        }
        if (compareRows(current.entry, head(child).entry) <= 0) break;
        heads[index] = head(child);
        index = child;
      }
      heads[index] = current;
    }
    try {
      for (const [reader, stream] of readers.entries()) {
        const next = stream.next();
        if (next.done) continue;
        memory?.adjust(rankedBytes(next.value));
        heads.push({ reader, entry: next.value });
      }
      for (let i = Math.floor(heads.length / 2) - 1; i >= 0; i--) siftDown(i);
      let emitted = 0;
      while (heads.length) {
        signal?.throwIfAborted();
        const first = head(0);
        memory?.adjust(-rankedBytes(first.entry));
        yield first.entry;
        const next = requireValue(readers[first.reader], 'Missing sort reader').next();
        if (next.done) {
          const last = requireValue(heads.pop(), 'Missing sort head');
          if (!heads.length) break;
          heads[0] = last;
        } else {
          memory?.adjust(rankedBytes(next.value));
          first.entry = next.value;
        }
        siftDown(0);
        if (++emitted % cooperativeYieldInterval === 0) {
          await cooperativeYield(signal);
        }
      }
    } finally {
      for (const reader of readers) {reader.return();}
      memory?.release();
    }
  }

  type SortRun = { id: number; maxBytes: number };

  async function compactSortRuns(
    store: ReturnType<typeof openSortSpill>,
    runs: SortRun[],
    compareRows: CompareRows,
    memory: MemoryReservation | undefined,
    signal: AbortSignal | undefined,
    availableBytes: number,
  ): Promise<SortRun[]> {
    let current = runs;
    let maxBytes = 1;
    for (const run of current) {
      maxBytes = Math.max(maxBytes, run.maxBytes);
    }
    const fanIn = Math.max(
      2, Math.min(32, Math.floor(availableBytes / maxBytes)),
    );
    while (current.length > fanIn) {
      const next: SortRun[] = [];
      for (let index = 0; index < current.length; index += fanIn) {
        const group = current.slice(index, index + fanIn);
        if (group.length === 1) {
          next.push(requireValue(group[0], 'Missing sort run'));
          continue;
        }
        const id = store.startRun();
        let offset = 0;
        let groupMax = 0;
        for (const run of group) {
          groupMax = Math.max(groupMax, run.maxBytes);
        }
        for await (const entry of mergeSortRuns(
          store, group.map((run) => run.id), compareRows, memory, signal,
        )) {
          store.add(id, offset++, entry);
        }
        for (const run of group) {
          store.removeRun(run.id);
        }
        next.push({ id, maxBytes: groupMax });
      }
      current = next;
    }
    return current;
  }

  function rankingHeap(
    order: readonly Key[],
    capacity: number,
    memory?: MemoryReservation,
  ) {
    return createRankingHeap<T>(
      (left, right) => compareOrder(left, right, order),
      capacity,
      memory && {
        adjust: (bytes) => memory.adjust(bytes),
        bytes: rankedBytes,
      },
    );
  }

  async function rankRows<Input>(
    input: AsyncIterable<Input, unknown, unknown> | undefined,
    project: (value: Input) => OrderedRow<T>,
    order: readonly Key[],
    capacity: number,
    signal?: AbortSignal,
    batches?: AsyncIterable<RowBatch<Input>, unknown, unknown>,
    memory?: MemoryReservation,
  ): Promise<RankedRow[]> {
    if (!capacity) {
      return [];
    }
    const ranked = rankingHeap(order, capacity, memory);
    let position = 0;
    const add = (value: Input) => {
      signal?.throwIfAborted();
      const { row, keys } = project(value);
      ranked.add(row, keys, position++);
    };
    await forEachRow(
      () => requireValue(input, 'Missing order input'),
      batches,
      add,
      signal,
    );
    return await ranked.sorted(signal);
  }

  async function* sortInput<Input>(
    input: AsyncIterable<Input, unknown, unknown> | undefined,
    batches: AsyncIterable<RowBatch<Input>, unknown, unknown> | undefined,
  ): AsyncGenerator<Input, void, unknown> {
    if (batches) {
      for await (const batch of batches) {yield* batchValues(batch);}
    } else {
      yield* requireValue(input, 'Missing order input');
    }
  }

  async function* sortWithSpill<Input>(
    input: AsyncIterable<Input, unknown, unknown> | undefined,
    project: (value: Input) => OrderedRow<T>,
    order: readonly Key[],
    signal: AbortSignal | undefined,
    batches: AsyncIterable<RowBatch<Input>, unknown, unknown> | undefined,
  ): AsyncGenerator<Row, void, unknown> {
    const budget = spill.workingMemory(signal);
    const memory = budget?.reserve('Sort');
    const compareRows: CompareRows = (left, right) =>
      compareOrder(left.keys, right.keys, order) ||
      left.position - right.position;
    const rows: RankedRow[] = [];
    const runs: SortRun[] = [];
    let storage: ReturnType<typeof openSortSpill> | undefined;
    let position = 0;

    async function flush() {
      if (!rows.length) {return;}
      await sortInterruptibly(rows, compareRows, signal);
      memory?.release();
      storage ??= openSortSpill(signal);
      const id = storage.startRun();
      let maxBytes = 0;
      for (let index = 0; index < rows.length; index++) {
        const entry = requireValue(rows[index], 'Missing sort row');
        maxBytes = Math.max(maxBytes, rankedBytes(entry));
        storage.add(id, index, entry);
        if ((index + 1) % cooperativeYieldInterval === 0) {
          await cooperativeYield(signal);
        }
      }
      rows.length = 0;
      runs.push({ id, maxBytes });
    }

    try {
      for await (const value of sortInput(input, batches)) {
        signal?.throwIfAborted();
        const entry = { ...project(value), position: position++ };
        const bytes = rankedBytes(entry);
        try {
          memory?.adjust(bytes);
        } catch (error) {
          if (!policy.isMemoryLimit(error) || !rows.length ||
              !findSpillRuntime()) {throw error;}
          await flush();
          memory?.adjust(bytes);
        }
        rows.push(entry);
        if (position % cooperativeYieldInterval === 0) {
          await cooperativeYield(signal);
        }
      }
      if (!storage) {
        await sortInterruptibly(rows, compareRows, signal);
        for (const entry of rows) {
          signal?.throwIfAborted();
          memory?.adjust(-rankedBytes(entry));
          yield entry.row;
        }
        return;
      }
      await flush();
      const store = requireValue(storage, 'Missing sort storage');
      const current = await compactSortRuns(
        store, runs, compareRows, memory, signal,
        budget?.availableBytes ?? Infinity,
      );
      for await (const entry of mergeSortRuns(
        store, current.map((run) => run.id), compareRows, memory, signal,
      )) {
        yield entry.row;
      }
    } finally {
      memory?.release();
      storage?.close();
    }
  }

  async function* sortRows<Input>(
    input: AsyncIterable<Input, unknown, unknown> | undefined,
    project: (value: Input) => OrderedRow<T>,
    order: readonly Key[],
    capacity: number,
    signal?: AbortSignal,
    batches?: AsyncIterable<RowBatch<Input>, unknown, unknown>,
  ): AsyncGenerator<Row, void, unknown> {
    if (capacity === Infinity && spill.limit('Sort', signal) !== undefined &&
        spill.workingMemory(signal)) {
      yield* sortWithSpill(input, project, order, signal, batches);
      return;
    }
    const memory = spill.workingMemory(signal)?.reserve(
      capacity === Infinity ? 'Sort' : 'TopN',
    );
    try {
      const rows: (RankedRow | undefined)[] = await rankRows(
        input, project, order, capacity, signal, batches, memory,
      );
      for (let index = 0; index < rows.length; index++) {
        signal?.throwIfAborted();
        const entry = requireValue(rows[index], 'Missing sorted row');
        rows[index] = undefined;
        memory?.adjust(-rankedBytes(entry));
        const { row } = entry;
        yield row;
      }
    } finally {
      memory?.release();
    }
  }

  return { sortRows, rankingHeap };
}
