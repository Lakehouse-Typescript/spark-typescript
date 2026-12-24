import type { ColumnarBatch } from './columnar.js';
import { cooperativeYield, cooperativeYieldDue } from './cooperative.js';

type Rows<T> = AsyncIterable<readonly T[], unknown, unknown>;
type Columns<T> = AsyncIterable<ColumnarBatch<T>, unknown, unknown>;
const columnInput = Symbol('columnInput');

interface WriteInput<T> extends Rows<T> {
  [columnInput]?: { batches: () => Columns<T>; suffix: readonly T[] };
}

/** Keep both paths lazy so a writer opens only the scan it consumes. */
export function writeInput<T>(
  rows: () => Rows<T>,
  batches: (() => Columns<T>) | undefined,
  suffix: readonly T[],
): Rows<T> {
  const input: WriteInput<T> = suffix.length ? {
    async *[Symbol.asyncIterator]() {
      for await (const row of rows()) yield [...row, ...suffix];
    },
  } : { [Symbol.asyncIterator]: () => rows()[Symbol.asyncIterator]() };
  if (batches) input[columnInput] = { batches, suffix };
  return input;
}

/** The encoder must consume the borrowed row synchronously and return an independent record. */
export async function* encodeWriteRows<T, RecordType>(
  input: WriteInput<T>,
  encode: (row: readonly T[]) => RecordType,
  signal?: AbortSignal,
): AsyncGenerator<RecordType, void, unknown> {
  signal?.throwIfAborted();
  const columns = input[columnInput];
  if (!columns) {
    for await (const row of input) {
      signal?.throwIfAborted();
      yield encode(row);
    }
    return;
  }
  const { suffix, batches } = columns;
  let work = 0;
  for await (const { vectors, rowCount } of batches()) {
    signal?.throwIfAborted();
    const row = new Array<T>(vectors.length + suffix.length);
    for (let i = 0; i < suffix.length; i++) row[vectors.length + i] = suffix[i]!;
    for (let i = 0; i < rowCount; i++) {
      signal?.throwIfAborted();
      if (cooperativeYieldDue(signal, ++work)) await cooperativeYield(signal);
      for (let j = 0; j < vectors.length; j++) row[j] = vectors[j]!.get(i);
      yield encode(row);
    }
  }
}

/** Offer a column stream alongside the ordinary iterable for compatible Iceberg writers. */
export function offerIcebergColumns<T>(
  output: object,
  input: WriteInput<T>,
  names: readonly string[],
  convert: (value: T, slot: number, offset: number) => unknown,
  consumed: (count: number) => void,
  signal?: AbortSignal,
): void {
  const columns = input[columnInput];
  if (!columns || !names.length) return;
  const { suffix, batches } = columns;
  Object.defineProperty(output, Symbol.for('iceberg-typescript.write-columns.v1'), {
    value: {
      names,
      async *batches() {
        signal?.throwIfAborted();
        for await (const { vectors, rowCount } of batches()) {
          if (vectors.length + suffix.length !== names.length) {
            throw new RangeError('INSERT values differ from the target column count');
          }
          for (let start = 0; start < rowCount; start += 4096) {
            signal?.throwIfAborted();
            const count = Math.min(4096, rowCount - start);
            const base = start;
            yield {
              rowCount: count,
              get(row: number, slot: number) {
                const value = slot < vectors.length
                  ? vectors[slot]!.get(base + row) : suffix[slot - vectors.length]!;
                return convert(value, slot, row);
              },
            };
            consumed(count);
            if (start + count < rowCount && signal) await cooperativeYield(signal);
          }
        }
      },
    },
  });
}
