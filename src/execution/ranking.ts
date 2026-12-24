import type { ColumnarBatch, ColumnVector } from './columnar.js';
import {
  cooperativeYield, cooperativeYieldInterval, cooperativeYieldsDisabled,
  cooperativeYieldsEnabled,
} from './cooperative.js';

export interface RankedRow<T> {
  readonly row: readonly T[];
  readonly keys: readonly T[];
  readonly position: number;
}

type CompareRows<T> = (left: RankedRow<T>, right: RankedRow<T>) => number;

function requireValue<T>(value: T | undefined, message: string): T {
  if (value === undefined) throw new RangeError(message);
  return value;
}

export function sortInterruptibly<T>(
  values: T[],
  compareValues: (left: T, right: T) => number,
  signal?: AbortSignal,
): T[] | Promise<T[]> {
  if (!signal) {
    return values.sort(compareValues);
  }
  const abortSignal = signal;
  if (cooperativeYieldsDisabled(abortSignal)) {
    abortSignal.throwIfAborted();
    values.sort(compareValues);
    abortSignal.throwIfAborted();
    return values;
  }
  return (async () => {
    let operations = 0;
    function checkpoint(): boolean {
      abortSignal.throwIfAborted();
      if (
        ++operations % cooperativeYieldInterval === 0 &&
        cooperativeYieldsEnabled(abortSignal)
      ) {
        return true;
      }
      return false;
    }
    function siftDown(start: number, end: number): number | undefined {
      let root = start;
      for (;;) {
        if (checkpoint()) {
          return root;
        }
        const left = 2 * root + 1;
        if (left >= end) {
          return;
        }
        let child = left;
        const right = left + 1;
        if (right < end) {
          if (
            compareValues(
              requireValue(values[left], 'Missing left sort value'),
              requireValue(values[right], 'Missing right sort value'),
            ) < 0
          ) {
            child = right;
          }
        }
        if (
          compareValues(
            requireValue(values[root], 'Missing root sort value'),
            requireValue(values[child], 'Missing child sort value'),
          ) >= 0
        ) {
          return;
        }
        [values[root], values[child]] = [
          requireValue(values[child], 'Missing child sort value'),
          requireValue(values[root], 'Missing root sort value'),
        ];
        root = child;
      }
    }
    for (let start = Math.floor(values.length / 2) - 1; start >= 0; start--) {
      let root: number | undefined = start;
      while (root !== undefined) {
        root = siftDown(root, values.length);
        if (root !== undefined) {
          await cooperativeYield(abortSignal);
        }
      }
    }
    for (let end = values.length - 1; end > 0; end--) {
      if (checkpoint()) {
        await cooperativeYield(abortSignal);
      }
      [values[0], values[end]] = [
        requireValue(values[end], 'Missing final sort value'),
        requireValue(values[0], 'Missing root sort value'),
      ];
      let root: number | undefined = 0;
      while (root !== undefined) {
        root = siftDown(root, end);
        if (root !== undefined) {
          await cooperativeYield(abortSignal);
        }
      }
    }
    abortSignal.throwIfAborted();
    return values;
  })();
}

function pushRanked<T>(
  heap: RankedRow<T>[],
  entry: RankedRow<T>,
  compareRows: CompareRows<T>,
): void {
  let index = heap.length;
  heap.push(entry);
  while (index > 0) {
    const parent = Math.floor((index - 1) / 2);
    const previous = requireValue(heap[parent], 'Missing heap parent');
    if (compareRows(previous, entry) >= 0) {
      break;
    }
    heap[index] = previous;
    index = parent;
  }
  heap[index] = entry;
}

function replaceWorst<T>(
  heap: RankedRow<T>[],
  entry: RankedRow<T>,
  compareRows: CompareRows<T>,
): void {
  let index = 0;
  for (;;) {
    const left = index * 2 + 1;
    const first = heap[left];
    if (!first) {
      break;
    }
    const second = heap[left + 1];
    const useSecond = second && compareRows(first, second) < 0;
    const child = useSecond ? second : first;
    if (compareRows(entry, child) >= 0) {
      break;
    }
    heap[index] = child;
    index = useSecond ? left + 1 : left;
  }
  heap[index] = entry;
}


/** Retain the best entries, breaking ties by original input position. */
export function rankingHeap<T>(
  compareKeys: (left: readonly T[], right: readonly T[]) => number,
  capacity: number,
  accounting?: {
    adjust(bytes: number): void;
    bytes(entry: RankedRow<T>): number;
  },
) {
  if (capacity !== Infinity && (!Number.isSafeInteger(capacity) || capacity < 0)) {
    throw new RangeError('Invalid ranking capacity');
  }
  const compareRows: CompareRows<T> = (left, right) =>
    compareKeys(left.keys, right.keys) ||
    left.position - right.position;
  const rows: RankedRow<T>[] = [];
  function worstFor(
    keys: readonly T[],
    position: number,
  ): RankedRow<T> | undefined | null {
    if (!capacity) {
      return null;
    }
    const worst = rows.length === capacity
      ? requireValue(rows[0], 'Missing worst row')
      : undefined;
    if (worst && (
      compareKeys(keys, worst.keys) || position - worst.position
    ) >= 0) {
      return null;
    }
    return worst;
  }
  function insert(entry: RankedRow<T>, worst: RankedRow<T> | undefined): void {
    accounting?.adjust(
      accounting.bytes(entry) - (worst ? accounting.bytes(worst) : 0),
    );
    if (worst) {
      replaceWorst(rows, entry, compareRows);
    } else if (capacity === Infinity) {
      rows.push(entry);
    } else {
      pushRanked(rows, entry, compareRows);
    }
  }
  return {
    add(row: readonly T[], keys: readonly T[], position: number) {
      const worst = worstFor(keys, position);
      if (worst === null) {
        return;
      }
      insert({ row, keys, position }, worst);
    },
    addLazy(
      keys: readonly T[],
      position: number,
      createRow: () => readonly T[],
    ) {
      const worst = worstFor(keys, position);
      if (worst === null) {
        return;
      }
      insert({ row: createRow(), keys: keys.slice(), position }, worst);
    },
    sorted: (signal?: AbortSignal) =>
      sortInterruptibly(rows, compareRows, signal),
  };
}

/** Read sort keys eagerly and projected payloads only for admitted rows. */
export async function rankColumnBatches<T>(
  batches: AsyncIterable<ColumnarBatch<T>, unknown, unknown>,
  ranked: ReturnType<typeof rankingHeap<T>>,
  projectionSlots: readonly number[],
  bindKeys: (vectors: readonly ColumnVector<T>[]) =>
    readonly ((row: number) => T)[],
  signal?: AbortSignal,
  missing: () => Error = () => new RangeError('Missing top-N projection vector'),
): Promise<(readonly T[])[]> {
  let position = 0;
  signal?.throwIfAborted();
  for await (const { vectors, rowCount } of batches) {
    signal?.throwIfAborted();
    const projections = projectionSlots.map(slot => {
      const vector = vectors[slot];
      if (!vector) throw missing();
      return vector;
    });
    const readers = bindKeys(vectors);
    const values = new Array<T>(readers.length);
    for (let row = 0; row < rowCount; row++, position++) {
      if (signal && position % cooperativeYieldInterval === 0) {
        await cooperativeYield(signal);
      }
      for (let key = 0; key < readers.length; key++) values[key] = readers[key]!(row);
      ranked.addLazy(values, position, () => projections.map(vector => vector.get(row)));
    }
  }
  signal?.throwIfAborted();
  return (await ranked.sorted(signal)).map(({ row }) => row);
}

type PartitionReader<T> = (cursor: {
  readonly vectors: readonly ColumnVector<T>[];
  index: number;
}) => T;

/** Preserve partition positions and hidden keys for the final distributed merge. */
export async function rankColumnPartition<T>(
  batches: AsyncIterable<ColumnarBatch<T>, unknown, unknown>,
  ranked: ReturnType<typeof rankingHeap<T>>,
  projections: readonly { read: PartitionReader<T>; defer: boolean }[],
  order: readonly ({ slot: number } | { read: PartitionReader<T> })[],
  signal?: AbortSignal,
): Promise<RankedRow<T>[]> {
  signal?.throwIfAborted();
  const eager = projections.map(({ defer }) => !defer);
  for (const key of order) {
    if ('slot' in key) {
      if (!projections[key.slot]) throw new RangeError('Missing projected order expression');
      eager[key.slot] = true;
    }
  }
  const slots = projections.flatMap((_, slot) => eager[slot] ? [slot] : []);
  const values = new Array<T>(projections.length);
  const keys = new Array<T>(order.length);
  let position = 0;
  for await (const { vectors, rowCount } of batches) {
    signal?.throwIfAborted();
    const cursor = { vectors, index: 0 };
    // addLazy consumes the callback synchronously and copies accepted keys.
    const materialize = () => projections.map(({ read }, slot) =>
      eager[slot] ? values[slot]! : read(cursor));
    for (; cursor.index < rowCount; cursor.index++) {
      if (signal && position % cooperativeYieldInterval === 0) await cooperativeYield(signal);
      for (const slot of slots) values[slot] = projections[slot]!.read(cursor);
      for (let i = 0; i < order.length; i++) {
        const key = order[i]!;
        keys[i] = 'slot' in key ? values[key.slot]! : key.read(cursor);
      }
      ranked.addLazy(keys, position++, materialize);
    }
  }
  signal?.throwIfAborted();
  return ranked.sorted(signal);
}

/** Build stable sorter records directly from vectors, including hidden order keys. */
export async function* orderedColumnBatches<T>(
  batches: AsyncIterable<ColumnarBatch<T>, unknown, unknown>,
  projections: readonly { read: PartitionReader<T> }[],
  order: readonly ({ slot: number } | { read: PartitionReader<T> })[],
  signal?: AbortSignal,
) {
  signal?.throwIfAborted();
  for await (const { vectors, rowCount } of batches) {
    signal?.throwIfAborted();
    yield (function* () {
      const cursor = { vectors, index: 0 };
      for (; cursor.index < rowCount; cursor.index++) {
        signal?.throwIfAborted();
        const row = projections.map(({ read }) => read(cursor));
        const keys = order.map(key => 'slot' in key ? row[key.slot]! : key.read(cursor));
        yield { row, keys };
      }
    })();
  }
}
