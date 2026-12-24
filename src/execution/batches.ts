import {
  cooperativeYield,
  cooperativeYieldDue,
  cooperativeYieldInterval,
  cooperativeYieldsEnabled,
} from './cooperative.js';
import { isAsyncIterable } from './async-iterable.js';
import type { ColumnarBatch, ColumnVector } from './columnar.js';
import { materializeColumnRow } from './columnar.js';
import type { WorkingMemory } from './memory.js';
import { memoryEstimateBytes } from './memory-estimates.js';

export type RowBatch<Input> =
  | Iterable<Input, unknown, unknown>
  | AsyncIterable<Input, unknown, unknown>;

interface MemoryReservationProvider {
  readonly availableBytes?: number;
  reserve(operator: string): {
    adjust(bytes: number): void;
    release(): void;
  };
}

const minimumBufferedBatchBudget = cooperativeYieldInterval * 1024;

export async function visitBatch<Input>(
  batch: RowBatch<Input>,
  visit: (row: Input) => void,
  signal: AbortSignal | undefined,
  startCount: number,
): Promise<number> {
  let count = startCount;
  if (isAsyncIterable(batch)) {
    for await (const row of batch) {
      visit(row);
      if (signal && ++count % cooperativeYieldInterval === 0) {
        if (cooperativeYieldsEnabled(signal)) {
          await cooperativeYield(signal);
        }
      }
    }
  } else {
    for (const row of batch) {
      visit(row);
      if (signal && ++count % cooperativeYieldInterval === 0) {
        if (cooperativeYieldsEnabled(signal)) {
          await cooperativeYield(signal);
        }
      }
    }
  }
  return count;
}

export async function* batchValues<Input>(
  batch: RowBatch<Input>,
): AsyncGenerator<Input, void, unknown> {
  if (isAsyncIterable(batch)) {
    for await (const value of batch) {
      yield value;
    }
  } else {
    for (const value of batch) {
      yield value;
    }
  }
}

export function mapBatch<Input, Output>(
  batch: RowBatch<Input>,
  map: (row: Input) => Output,
  signal?: AbortSignal,
): RowBatch<Output> {
  if (isAsyncIterable(batch)) {
    return (async function* () {
      for await (const row of batch) {
        signal?.throwIfAborted();
        yield map(row);
      }
    })();
  }
  return (function* () {
    for (const row of batch) {
      signal?.throwIfAborted();
      yield map(row);
    }
  })();
}

export function filterBatch<Input>(
  batch: RowBatch<Input>,
  keep: (row: Input) => boolean,
  signal?: AbortSignal,
): RowBatch<Input> {
  if (isAsyncIterable(batch)) {
    return (async function* () {
      for await (const row of batch) {
        signal?.throwIfAborted();
        if (keep(row)) {
          yield row;
        }
      }
    })();
  }
  return (function* () {
    for (const row of batch) {
      signal?.throwIfAborted();
      if (keep(row)) {
        yield row;
      }
    }
  })();
}

export async function forEachRow<Input>(
  rows: () => AsyncIterable<Input, unknown, unknown>,
  batches: AsyncIterable<RowBatch<Input>, unknown, unknown> | undefined,
  visit: (row: Input) => void,
  signal?: AbortSignal,
): Promise<void> {
  let count = 0;
  if (batches) {
    for await (const batch of batches) {
      count = await visitBatch(batch, visit, signal, count);
    }
  } else {
    for await (const row of rows()) {
      visit(row);
      if (
        signal &&
        ++count % cooperativeYieldInterval === 0 &&
        cooperativeYieldsEnabled(signal)
      ) {
        await cooperativeYield(signal);
      }
    }
  }
}

export async function* flattenBatches<T>(
  batches: AsyncIterable<RowBatch<T>, unknown, unknown>,
  signal?: AbortSignal,
): AsyncGenerator<T, void, unknown> {
  let count = 0;
  for await (const batch of batches) {
    if (isAsyncIterable(batch)) {
      for await (const row of batch) {
        if (
          signal &&
          ++count % cooperativeYieldInterval === 0 &&
          cooperativeYieldsEnabled(signal)
        ) {
          await cooperativeYield(signal);
        }
        yield row;
      }
    } else {
      for (const row of batch) {
        if (
          signal &&
          ++count % cooperativeYieldInterval === 0 &&
          cooperativeYieldsEnabled(signal)
        ) {
          await cooperativeYield(signal);
        }
        yield row;
      }
    }
  }
}

export async function* transformBatches<Input, Output>(
  batches: AsyncIterable<RowBatch<Input>, unknown, unknown>,
  transform: (batch: RowBatch<Input>) => RowBatch<Output>,
  signal?: AbortSignal,
  coalesce = true,
  memory?: MemoryReservationProvider,
): AsyncGenerator<RowBatch<Output>, void, unknown> {
  const reservation = memory?.reserve('Batch transform');
  try {
    for await (const batch of batches) {
      signal?.throwIfAborted();
      const transformed = transform(batch);
      if (!signal || !coalesce ||
          (memory?.availableBytes !== undefined &&
           memory.availableBytes < minimumBufferedBatchBudget)) {
        yield transformed;
        continue;
      }
      let chunk: Output[] = [];
      if (!isAsyncIterable(transformed)) {
        for (const value of transformed) {
          signal.throwIfAborted();
          reservation?.adjust(memoryEstimateBytes.rowReference);
          chunk.push(value);
          if (chunk.length === cooperativeYieldInterval) {
            yield chunk;
            reservation?.release();
            chunk = [];
            if (cooperativeYieldsEnabled(signal)) await cooperativeYield(signal);
          }
        }
        if (chunk.length) {
          yield chunk;
          reservation?.release();
        }
        continue;
      }
      for await (const value of batchValues(transformed)) {
        signal.throwIfAborted();
        reservation?.adjust(memoryEstimateBytes.rowReference);
        chunk.push(value);
        const full = chunk.length === cooperativeYieldInterval;
        if (full) {
          yield chunk;
          reservation?.release();
          chunk = [];
        }
        if (full && cooperativeYieldsEnabled(signal)) {
          await cooperativeYield(signal);
        }
      }
      if (chunk.length) {
        yield chunk;
        reservation?.release();
      }
    }
  } finally {
    reservation?.release();
  }
}

export async function* materializeColumnBatches<T>(
  input: AsyncIterable<ColumnarBatch<T>, unknown, unknown>,
  signal?: AbortSignal,
  offset = 0,
  limit = Infinity,
  _memory?: WorkingMemory<T>,
): AsyncGenerator<RowBatch<readonly T[]>, void, unknown> {
  if (!limit) {
    return;
  }
  for await (const { rowCount, vectors } of input) {
      signal?.throwIfAborted();
      if (rowCount <= offset) {
        offset -= rowCount;
        continue;
      }
      const start = offset;
      const end = Math.min(rowCount, start + limit);
      let chunkStart = start;
      while (chunkStart < end) {
        const chunkEnd = Math.min(end, chunkStart + cooperativeYieldInterval);
        const first = chunkStart;
        const rows = (function* () {
          for (let index = first; index < chunkEnd; index++) {
            signal?.throwIfAborted();
            yield materializeColumnRow(vectors, index);
          }
        })();
        const reservation = _memory?.reserve('Column batch materialization');
        try {
          if (_memory && _memory.availableBytes < minimumBufferedBatchBudget) {
            yield rows;
          } else if (!reservation) {
            yield Array.from(rows);
          } else {
            let chunk: T[][] = [];
            for (const row of rows) {
              if (!reservation.tryRow(row, memoryEstimateBytes.rowReference)) {
                if (chunk.length) {
                  yield chunk;
                  reservation.release();
                  chunk = [];
                }
                if (!reservation.tryRow(row, memoryEstimateBytes.rowReference)) {
                  yield [row];
                  continue;
                }
              }
              chunk.push(row);
            }
            if (chunk.length) yield chunk;
          }
        } finally {
          reservation?.release();
        }
        chunkStart = chunkEnd;
        if (signal && chunkStart < end && cooperativeYieldsEnabled(signal)) {
          await cooperativeYield(signal);
        }
      }
      limit -= end - start;
      if (!limit) {
        return;
      }
      offset = 0;
  }
}

/** Materialize one output row per pull without buffering the rest of the batch. */
export async function* streamColumnRows<T>(
  input: AsyncIterable<ColumnarBatch<T>, unknown, unknown>,
  signal?: AbortSignal,
): AsyncGenerator<readonly T[], void, unknown> {
  let processed = 0;
  for await (const { rowCount, vectors } of input) {
    for (let index = 0; index < rowCount; index++) {
      if (signal && cooperativeYieldDue(signal, ++processed)) await cooperativeYield(signal);
      signal?.throwIfAborted();
      yield materializeColumnRow(vectors, index);
    }
  }
  signal?.throwIfAborted();
}

function columnSlice<T>(
  vector: ColumnVector<T>,
  start: number,
  count: number,
): ColumnVector<T> {
  const at = (index: number) => {
    if (!Number.isSafeInteger(index) || index < 0 || index >= count) {
      throw new RangeError('Column page requested an unknown row');
    }
    return start + index;
  };
  const coefficient = vector.decimalCoefficient;
  return {
    get: (index) => vector.get(at(index)),
    ...(coefficient && {
      decimalCoefficient: (index: number) => coefficient.call(vector, at(index)),
    }),
  };
}

/** Apply OFFSET and LIMIT while preserving column vectors. */
export async function* pageColumnBatches<T>(
  input: AsyncIterable<ColumnarBatch<T>, unknown, unknown>,
  offset: number,
  limit: number,
  signal?: AbortSignal,
  evaluateSkipped?: (vectors: readonly ColumnVector<T>[], index: number) => void,
): AsyncGenerator<ColumnarBatch<T>, void, unknown> {
  if (!Number.isSafeInteger(offset) || offset < 0) {
    throw new RangeError('Invalid column page offset');
  }
  if (limit !== Infinity && (!Number.isSafeInteger(limit) || limit < 0)) {
    throw new RangeError('Invalid column page limit');
  }
  if (!limit) {
    return;
  }
  for await (const batch of input) {
    signal?.throwIfAborted();
    if (evaluateSkipped && offset) {
      const end = Math.min(offset, batch.rowCount);
      for (let i = 0; i < end; i++) {
        if (signal && cooperativeYieldDue(signal, i + 1)) await cooperativeYield(signal);
        evaluateSkipped(batch.vectors, i);
      }
    }
    if (batch.rowCount <= offset) {
      offset -= batch.rowCount;
      continue;
    }
    const start = offset;
    const count = Math.min(batch.rowCount - start, limit);
    if (count > 0) {
      yield {
        rowCount: count,
        vectors: batch.vectors.map((vector) =>
          columnSlice(vector, start, count),
        ),
      };
      limit -= count;
    }
    if (!limit) {
      return;
    }
    offset = 0;
  }
}

