import type { ColumnarBatch, ColumnVector } from './columnar.js';
import { materializeColumnRow } from './columnar.js';
import { cooperativeYield, cooperativeYieldDue } from './cooperative.js';
import type { WorkingMemory } from './memory.js';
import { memoryEstimateBytes } from './memory-estimates.js';

export interface ResultBatchOptions {
  /** Maximum rows per batch. Source batches may be smaller. */
  readonly batchSize?: number | undefined;
  /** Take ownership of values before advancing a source that reuses buffers. */
  readonly copy?: boolean | undefined;
}

interface ResultSource<T> {
  readonly width: number;
  readonly rows: () => AsyncIterable<readonly T[], unknown, unknown>;
  readonly columns?: (() => AsyncIterable<ColumnarBatch<T>, unknown, unknown>) | undefined;
  readonly memory?: WorkingMemory<T> | undefined;
  readonly limit?: number | undefined;
  readonly exceeded?: ((actual: number) => void) | undefined;
}

function position(index: number, count: number): number {
  if (!Number.isInteger(index) || index < 0 || index >= count) throw new RangeError('Result batch requested an unknown row');
  return index;
}

function slice<T>(vector: ColumnVector<T>, start: number, count: number): ColumnVector<T> {
  const at = (index: number) => start + position(index, count);
  const coefficient = vector.decimalCoefficient;
  return {
    get: index => vector.get(at(index)),
    ...(coefficient && { decimalCoefficient: (index: number) => coefficient.call(vector, at(index)) }),
  };
}

function buffered<T>(rows: (readonly T[])[], width: number): ColumnarBatch<T> {
  return {
    rowCount: rows.length,
    vectors: Array.from({ length: width }, (_, slot) => ({
      get(index: number) {
        const row = rows[position(index, rows.length)]!;
        if (row.length !== width || row[slot] === undefined) {
          throw new RangeError('Result row does not match its schema');
        }
        return row[slot]!;
      },
    })),
  };
}

/** Pull one page at a time, retaining vector views until the consumer advances. */
export async function* streamResultBatches<T>(
  source: ResultSource<T>, { batchSize = 4096, copy = false }: ResultBatchOptions = {}, signal?: AbortSignal,
): AsyncGenerator<ColumnarBatch<T>, void, unknown> {
  signal?.throwIfAborted();
  if (!Number.isSafeInteger(batchSize) || batchSize < 1) throw new RangeError('Invalid result batch size');
  const memory = source.memory?.reserve('Result');
  const limit = source.limit ?? Infinity;
  let emitted = 0;
  const capacity = () => {
    if (emitted >= limit) {
      if (source.exceeded) source.exceeded(emitted + 1);
      throw new RangeError('Result row limit exceeded');
    }
    return Math.min(batchSize, limit - emitted);
  };
  const retain = (row: readonly T[]) => {
    memory?.row(row, memoryEstimateBytes.rowReference);
    return copy ? structuredClone(row) : row.slice();
  };
  try {
    if (source.columns) {
      for await (const batch of source.columns()) {
        signal?.throwIfAborted();
        for (let start = 0; start < batch.rowCount;) {
          signal?.throwIfAborted();
          const count = Math.min(capacity(), batch.rowCount - start);
          if (copy) {
            const rows = [];
            for (let i = 0; i < count; i++) {
              if (signal && cooperativeYieldDue(signal, emitted + i + 1)) await cooperativeYield(signal);
              rows.push(retain(materializeColumnRow(batch.vectors, start + i)));
            }
            signal?.throwIfAborted();
            yield buffered(rows, source.width);
            memory?.release();
          } else {
            yield { rowCount: count, vectors: batch.vectors.map(vector => slice(vector, start, count)) };
          }
          signal?.throwIfAborted();
          start += count;
          emitted += count;
        }
      }
    } else {
      let rows: (readonly T[])[] = [];
      for await (const row of source.rows()) {
        signal?.throwIfAborted();
        const count = capacity();
        if (signal && cooperativeYieldDue(signal, emitted + rows.length + 1)) await cooperativeYield(signal);
        rows.push(retain(row));
        if (rows.length === count) {
          yield buffered(rows, source.width);
          signal?.throwIfAborted();
          emitted += rows.length;
          rows = [];
          memory?.release();
        }
      }
      signal?.throwIfAborted();
      if (rows.length) yield buffered(rows, source.width);
    }
    signal?.throwIfAborted();
  } finally {
    memory?.release();
  }
}
