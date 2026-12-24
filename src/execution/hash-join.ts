import type { ColumnarBatch, ColumnVector } from './columnar.js';
import type { RowBatch } from './batches.js';
import { isAsyncIterable } from './async-iterable.js';
import { cooperativeYield, cooperativeYieldDue } from './cooperative.js';

export type JoinKey = string | number | bigint;
export type JoinMode = 'pairs' | 'semi' | 'anti';
type Row<T> = readonly T[];

export interface JoinEntry<T> {
  row: Row<T>;
  matched?: boolean;
  key?: JoinKey | null;
  /** Number of identical key-only build rows represented by this entry. */
  multiplicity?: number;
}

export type JoinBucket<T> = JoinEntry<T> | JoinEntry<T>[];
export type JoinMatch<T> = (
  row: Row<T>, entry: JoinEntry<T>, reusable?: boolean,
) => Row<T> | undefined;

export interface JoinProbe<T> {
  mode: JoinMode;
  match: JoinMatch<T>;
  project(row: Row<T>): Row<T>;
  unmatchedProbe(row: Row<T>): Row<T> | undefined;
  comparison?: ((signal?: AbortSignal) => void) | undefined;
}

export function probeRows<T>(
  options: JoinProbe<T>,
  lookup: (row: Row<T>) => JoinBucket<T> | undefined,
  reusable: boolean | undefined,
  signal?: AbortSignal,
): (rows: RowBatch<Row<T>>) => RowBatch<Row<T>> {
  const { mode, match, project, comparison, unmatchedProbe } = options;
  let visited = 0;
  function* sync(rows: Iterable<Row<T>, unknown, unknown>) {
    for (const row of rows) {
      const bucket = lookup(row);
      let found = false;
      if (bucket) {
        const many = Array.isArray(bucket);
        const count = many ? bucket.length : 1;
        for (let i = 0; i < count; i++) {
          const entry = many ? bucket[i]! : bucket;
          const copies = mode === 'pairs' ? entry.multiplicity ?? 1 : 1;
          for (let copy = 0; copy < copies; copy++) {
            comparison?.(signal);
            const result = match(row, entry, !many && copies === 1 ? reusable : false);
            if (result === undefined) break;
            found = true;
            if (mode !== 'anti') yield result;
          }
          if (found && mode !== 'pairs') break;
        }
      }
      if (!found) {
        const result = mode === 'anti' ? project(row)
          : mode === 'pairs' ? unmatchedProbe(row) : undefined;
        if (result !== undefined) yield result;
      }
    }
  }
  async function* asyncProbe(rows: RowBatch<Row<T>>) {
    signal?.throwIfAborted();
    for await (const row of rows) {
      if (signal && cooperativeYieldDue(signal, ++visited)) await cooperativeYield(signal);
      const bucket = lookup(row);
      let found = false;
      if (bucket) {
        const many = Array.isArray(bucket);
        const count = many ? bucket.length : 1;
        for (let i = 0; i < count; i++) {
          const entry = many ? bucket[i]! : bucket;
          const copies = mode === 'pairs' ? entry.multiplicity ?? 1 : 1;
          for (let copy = 0; copy < copies; copy++) {
            if (signal && cooperativeYieldDue(signal, ++visited)) await cooperativeYield(signal);
            comparison?.(signal);
            const result = match(row, entry, !many && copies === 1 ? reusable : false);
            if (result === undefined) break;
            found = true;
            if (mode !== 'anti') yield result;
          }
          if (found && mode !== 'pairs') break;
        }
      }
      if (!found) {
        const result = mode === 'anti' ? project(row)
          : mode === 'pairs' ? unmatchedProbe(row) : undefined;
        if (result !== undefined) yield result;
      }
    }
    signal?.throwIfAborted();
  }
  return rows => signal || isAsyncIterable(rows) ? asyncProbe(rows) : sync(rows);
}

export function probeColumns<T>(
  slot: number,
  { vectors, rowCount }: ColumnarBatch<T>,
  index: ReadonlyMap<JoinKey, JoinBucket<T>>,
  hash: (value: T) => JoinKey,
  match: JoinMatch<T>,
  signal?: AbortSignal,
  project?: (vectors: readonly ColumnVector<T>[], row: number, value: T, entry: JoinEntry<T>) => Row<T>,
  comparison?: (signal?: AbortSignal) => void,
  missingKey: () => Error = () => new RangeError('Missing join probe key vector'),
): RowBatch<Row<T>> {
  function keyVector() {
    const key = vectors[slot];
    if (!key) throw missingKey();
    return key;
  }
  function output(row: number, value: T, entry: JoinEntry<T>) {
    comparison?.(signal);
    return project ? project(vectors, row, value, entry)
      : match(vectors.map((vector, i) => i === slot ? value : vector.get(row)), entry);
  }
  function* sync() {
    const key = keyVector();
    for (let row = 0; row < rowCount; row++) {
      const value = key.get(row);
      if (value === null) continue;
      const bucket = index.get(hash(value));
      if (!bucket) continue;
      if (Array.isArray(bucket)) {
        for (const entry of bucket) {
          const result = output(row, value, entry);
          if (result !== undefined) yield result;
        }
      } else {
        for (let copy = 0; copy < (bucket.multiplicity ?? 1); copy++) {
          const result = output(row, value, bucket);
          if (result !== undefined) yield result;
        }
      }
    }
  }
  async function* asyncProbe(abort: AbortSignal) {
    const key = keyVector();
    let work = 0;
    abort.throwIfAborted();
    for (let row = 0; row < rowCount; row++) {
      if (cooperativeYieldDue(abort, ++work)) await cooperativeYield(abort);
      const value = key.get(row);
      if (value === null) continue;
      const bucket = index.get(hash(value));
      if (!bucket) continue;
      if (Array.isArray(bucket)) {
        for (const entry of bucket) {
          if (cooperativeYieldDue(abort, ++work)) await cooperativeYield(abort);
          const result = output(row, value, entry);
          if (result !== undefined) yield result;
        }
      } else {
        for (let copy = 0; copy < (bucket.multiplicity ?? 1); copy++) {
          if (cooperativeYieldDue(abort, ++work)) await cooperativeYield(abort);
          const result = output(row, value, bucket);
          if (result !== undefined) yield result;
        }
      }
    }
    abort.throwIfAborted();
  }
  return signal ? asyncProbe(signal) : sync();
}

/** Probe direct column keys without constructing a full input row. */
export function probeColumnKeys<T>(
  batch: ColumnarBatch<T>,
  index: ReadonlyMap<JoinKey, JoinBucket<T>>,
  key: (vectors: readonly ColumnVector<T>[], row: number) => JoinKey | null,
  project: (vectors: readonly ColumnVector<T>[], row: number, entry: JoinEntry<T> | undefined) => Row<T>,
  keepProbe: boolean,
  keepBuild: boolean,
  signal?: AbortSignal,
  comparison?: (signal?: AbortSignal) => void,
): RowBatch<Row<T>> {
  const { vectors, rowCount } = batch;
  function lookup(row: number) {
    const value = key(vectors, row);
    return value === null ? undefined : index.get(value);
  }
  function output(row: number, entry: JoinEntry<T>) {
    comparison?.(signal);
    if (keepBuild) entry.matched = true;
    return project(vectors, row, entry);
  }
  function* sync() {
    for (let row = 0; row < rowCount; row++) {
      const bucket = lookup(row);
      if (!bucket) {
        if (keepProbe) yield project(vectors, row, undefined);
      } else if (Array.isArray(bucket)) {
        for (const entry of bucket) yield output(row, entry);
      } else {
        for (let copy = 0; copy < (bucket.multiplicity ?? 1); copy++) {
          yield output(row, bucket);
        }
      }
    }
  }
  async function* asyncProbe(abort: AbortSignal) {
    let work = 0;
    abort.throwIfAborted();
    for (let row = 0; row < rowCount; row++) {
      if (cooperativeYieldDue(abort, ++work)) await cooperativeYield(abort);
      const bucket = lookup(row);
      if (!bucket) {
        if (keepProbe) yield project(vectors, row, undefined);
      } else if (Array.isArray(bucket)) {
        for (const entry of bucket) {
          if (cooperativeYieldDue(abort, ++work)) await cooperativeYield(abort);
          yield output(row, entry);
        }
      } else {
        for (let copy = 0; copy < (bucket.multiplicity ?? 1); copy++) {
          if (cooperativeYieldDue(abort, ++work)) await cooperativeYield(abort);
          yield output(row, bucket);
        }
      }
    }
    abort.throwIfAborted();
  }
  return signal ? asyncProbe(signal) : sync();
}
