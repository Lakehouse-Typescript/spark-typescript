import type { ColumnarBatch, ColumnVector } from './columnar.js';
import { cooperativeYield, cooperativeYieldDue, cooperativeYieldInterval } from './cooperative.js';
import type { WorkingMemory } from './memory.js';
import { memoryEstimateBytes } from './memory-estimates.js';

export interface ColumnCursor<T> {
  readonly vectors: readonly ColumnVector<T>[];
  readonly index: number;
}

export function projectColumns<T>(
  batch: ColumnarBatch<T>,
  slots: readonly number[],
  missing: () => Error = () => new RangeError('Missing projection column'),
): ColumnarBatch<T> {
  return {
    rowCount: batch.rowCount,
    vectors: slots.map(slot => {
      const vector = batch.vectors[slot];
      if (vector === undefined) throw missing();
      return vector;
    }),
  };
}

function selectedVector<T>(
  vector: ColumnVector<T>,
  position: (index: number) => number,
): ColumnVector<T> {
  const decimal = vector.decimalCoefficient;
  return {
    get: index => vector.get(position(index)),
    ...(decimal && {
      decimalCoefficient: (index: number) => decimal.call(vector, position(index)),
    }),
  };
}

/** The predicate borrows a cursor which is reused for the duration of a batch. */
export async function* filterColumnBatches<T>(
  input: AsyncIterable<ColumnarBatch<T>, unknown, unknown>,
  keep: (cursor: ColumnCursor<T>) => boolean,
  signal?: AbortSignal,
  maximumMatches = Infinity,
  memory?: WorkingMemory<T>,
): AsyncGenerator<ColumnarBatch<T>, void, unknown> {
  signal?.throwIfAborted();
  if (maximumMatches === 0) return;
  let work = 0;
  for await (const batch of input) {
    const reservation = memory?.reserve('Column selection');
    try {
      const { rowCount, vectors } = batch;
      const cursor = { vectors, index: 0 };
      // A contiguous leading run maps to itself. Only store later matches.
      let prefix = 0;
      let size = 0;
      let positions: Uint16Array | Uint32Array | Float64Array | undefined;
      const BufferType = rowCount <= 65536 ? Uint16Array
        : rowCount <= 4294967296 ? Uint32Array : Float64Array;
      for (let index = 0; index < rowCount; index++) {
        if (signal && cooperativeYieldDue(signal, ++work)) await cooperativeYield(signal);
        cursor.index = index;
        if (!keep(cursor)) continue;
        maximumMatches--;
        if (index === prefix) {
          prefix++;
          if (!maximumMatches) break;
          continue;
        }
        if (!positions || size === positions.length) {
          const capacity = Math.min(rowCount - prefix, Math.max(32, size * 2));
          const bytes = capacity * BufferType.BYTES_PER_ELEMENT + memoryEstimateBytes.typedArrayView;
          reservation?.adjust(bytes);
          const next = new BufferType(capacity);
          if (positions) {
            next.set(positions);
            reservation?.adjust(-positions.byteLength - memoryEstimateBytes.typedArrayView);
          }
          positions = next;
        }
        positions[size++] = index;
        if (!maximumMatches) break;
      }
      signal?.throwIfAborted();
      if (prefix === rowCount) {
        yield batch;
      } else if (prefix + size > 0) {
        const position = (index: number) => {
          if (!Number.isInteger(index) || index < 0 || index >= prefix + size) {
            throw new RangeError('Invalid selected row index');
          }
          return index < prefix ? index : positions![index - prefix]!;
        };
        yield {
          rowCount: prefix + size,
          vectors: vectors.map(vector => selectedVector(vector, position)),
        };
      }
    } finally {
      reservation?.release();
    }
    if (!maximumMatches) return;
  }
}

/** Evaluate the select list together so a projected-away expression can still raise a SQL error. */
export async function* computedColumnBatches<T>(
  input: AsyncIterable<ColumnarBatch<T>, unknown, unknown>,
  expressions: readonly ((cursor: ColumnCursor<T>) => T)[],
  signal?: AbortSignal,
  access: 'random' | 'sequential' = 'random',
  memory?: WorkingMemory<T>,
): AsyncGenerator<ColumnarBatch<T>, void, unknown> {
  signal?.throwIfAborted();
  for await (const { rowCount, vectors } of input) {
    signal?.throwIfAborted();
    const reservation = memory?.reserve('Column projection');
    try {
      const cache: T[][] | undefined = access === 'random' ? [] : undefined;
      const current = new Array<T>(expressions.length);
      let lastRead = -1;
      const cursor = {
        index: 0,
        vectors: vectors.map(vector => {
          let last = -1;
          let value: T;
          return {
            get(index: number) {
              if (index !== last) {
                value = vector.get(index);
                last = index;
              }
              return value;
            },
          };
        }),
      };
      function at(index: number): T[] {
        if (!Number.isInteger(index) || index < 0 || index >= rowCount) {
          throw new RangeError('Invalid computed column index');
        }
        signal?.throwIfAborted();
        cursor.index = index;
        if (cache) {
          let values = cache[index];
          if (!values) {
            values = expressions.map(evaluate => evaluate(cursor));
            reservation?.row(values, memoryEstimateBytes.rowReference);
            cache[index] = values;
          }
          return values;
        }
        if (index < lastRead) throw new RangeError('Sequential projection cannot rewind');
        if (index !== lastRead) {
          // An expression failure must not expose a partially overwritten earlier row.
          lastRead = -1;
          reservation?.release();
          for (let slot = 0; slot < expressions.length; slot++) {
            current[slot] = expressions[slot]!(cursor);
          }
          reservation?.row(current, memoryEstimateBytes.container);
          lastRead = index;
        }
        return current;
      }
      yield {
        rowCount,
        vectors: expressions.map((_, slot) => ({ get: (index: number) => at(index)[slot]! })),
      };
    } finally {
      reservation?.release();
    }
  }
}

/** Row consumers need only the output row. Reuse a cursor and leave input vectors in place. */
export async function* projectedRowBatches<T>(
  input: AsyncIterable<ColumnarBatch<T>, unknown, unknown>,
  expressions: readonly ((cursor: ColumnCursor<T>) => T)[],
  signal?: AbortSignal,
): AsyncGenerator<Iterable<readonly T[]>, void, unknown> {
  signal?.throwIfAborted();
  for await (const { rowCount, vectors } of input) {
    signal?.throwIfAborted();
    yield (function* () {
      const cursor = { vectors, index: 0 };
      for (; cursor.index < rowCount; cursor.index++) {
        signal?.throwIfAborted();
        yield expressions.map(evaluate => evaluate(cursor));
      }
    })();
  }
}

/** The consumer must copy each accepted projection before advancing the iterator. */
export async function* borrowedColumnProjections<T>(
  input: AsyncIterable<ColumnarBatch<T>, unknown, unknown>,
  expressions: readonly ((cursor: ColumnCursor<T>) => T)[],
  keep: ((cursor: ColumnCursor<T>) => boolean) | undefined,
  signal?: AbortSignal,
): AsyncGenerator<Iterable<readonly T[]>, void, unknown> {
  signal?.throwIfAborted();
  for await (const { rowCount, vectors } of input) {
    signal?.throwIfAborted();
    const values = new Array<T>(expressions.length);
    for (let start = 0; start < rowCount; start += cooperativeYieldInterval) {
      if (signal && start && cooperativeYieldDue(signal, start)) await cooperativeYield(signal);
      const end = Math.min(start + cooperativeYieldInterval, rowCount);
      const first = start;
      yield (function* () {
        const cursor = { vectors, index: first };
        for (; cursor.index < end; cursor.index++) {
          signal?.throwIfAborted();
          if (keep && !keep(cursor)) continue;
          for (let slot = 0; slot < expressions.length; slot++) {
            values[slot] = expressions[slot]!(cursor);
          }
          yield values;
        }
      })();
    }
  }
}
