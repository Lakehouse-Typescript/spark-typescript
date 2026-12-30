import type { PartitionAggregation, PartitionGroup, PartitionPredicate, PartitionTopN } from './partition-plan.js';

/** A column view. Implementations may read typed buffers or compute values on demand. */
export interface ColumnVector<Value> {
  get(index: number): Value;
  decimalCoefficient?(index: number): bigint | null;
}

export interface ColumnarBatch<Value> {
  readonly rowCount: number;
  readonly vectors: readonly ColumnVector<Value>[];
}

export function columnVector<Value>(
  values: ArrayLike<Value>,
  missing: () => Error = () => new RangeError('Missing column value'),
): ColumnVector<Value> {
  return {
    get(index) {
      const value = values[index];
      if (value === undefined) throw missing();
      return value;
    },
  };
}

export function materializeColumnRow<Value>(
  vectors: readonly ColumnVector<Value>[],
  index: number,
  missing: () => Error = () => new RangeError('Missing column vector'),
): Value[] {
  const row = new Array<Value>(vectors.length);
  for (let column = 0; column < vectors.length; column++) {
    const vector = vectors[column];
    if (vector === undefined) throw missing();
    row[column] = vector.get(index);
  }
  return row;
}

/** A half-open sequence with exact cardinality and constant-size vector storage. */
export function bigintRange(start: bigint, end: bigint, step = 1n) {
  if (step === 0n) throw new RangeError('Range step must be nonzero');
  const distance = step > 0n ? end - start : start - end;
  const stride = step > 0n ? step : -step;
  const count = distance > 0n ? (distance - 1n) / stride + 1n : 0n;
  return {
    count,
    async *batches(signal?: AbortSignal, batchSize = 4096): AsyncGenerator<ColumnarBatch<bigint>> {
      if (!Number.isSafeInteger(batchSize) || batchSize < 1) throw new RangeError('Invalid batch size');
      const width = BigInt(batchSize);
      for (let offset = 0n; offset < count; offset += width) {
        signal?.throwIfAborted();
        const remaining = count - offset;
        const rowCount = Number(remaining < width ? remaining : width);
        const base = start + offset * step;
        yield { rowCount, vectors: [{ get: (index: number) => base + BigInt(index) * step }] };
      }
    },
  };
}

/** Sum and prefix bounds for a finite arithmetic progression. */
export function bigintRangeTotals(start: bigint, step: bigint, count: bigint) {
  if (step === 0n || count < 0n) throw new RangeError('Invalid range progression');
  const prefix = (length: bigint) => length * (2n * start + (length - 1n) * step) / 2n;
  const total = prefix(count);
  let low = total < 0n ? total : 0n;
  let high = total > 0n ? total : 0n;
  // Prefix extrema occur at the endpoints or where the terms cross zero.
  const crossing = -start / step;
  for (let delta = -1n; delta <= 2n; delta++) {
    const length = crossing + delta;
    if (length < 0n || length > count) continue;
    const value = prefix(length);
    if (value < low) low = value;
    if (value > high) high = value;
  }
  return { count, total, low, high };
}

/** Restrict a progression to one contiguous slice, preserving input order. */
function rangeSlice(
  start: bigint, step: bigint, count: bigint, width: number, predicate?: PartitionPredicate,
) {
  if (!predicate) { return { start, count }; }
  // Work in ascending order so strict bounds and off-stride values use the
  // same lower bound search for either sign of the step.
  const first = step > 0n ? start : start + (count - 1n) * step;
  const stride = step > 0n ? step : -step;
  const lowerBound = (value: bigint) => value <= first ? 0n : (value - first - 1n) / stride + 1n;
  let from = 0n;
  let to = count;
  function restrict(filter: PartitionPredicate): boolean {
    if (filter.kind === 'and') { return restrict(filter.left) && restrict(filter.right); }
    if (filter.kind === 'literal') {
      if (!filter.value) { to = 0n; }
      return true;
    }
    if (filter.kind !== 'compare' && filter.kind !== 'null') { return false; }
    if (!Number.isInteger(filter.slot) || filter.slot < 0 || filter.slot >= width) { return false; }
    if (filter.kind === 'null') {
      if (!filter.negated) { to = 0n; }
      return true;
    }
    if (filter.op === '!=') { return false; }
    const { op, value } = filter;
    if (op === '>' || op === '>=' || op === '=') {
      const index = lowerBound(op === '>' ? value + 1n : value);
      if (index > from) { from = index; }
    }
    if (op === '<' || op === '<=' || op === '=') {
      const index = lowerBound(op === '<' ? value : value + 1n);
      if (index < to) { to = index; }
    }
    return true;
  }
  if (!restrict(predicate)) { return; }
  const offset = step > 0n ? from : count - to;
  return { start: start + offset * step, count: to > from ? to - from : 0n };
}

/** One non-null bigint id column, with exact totals for contiguous selections. */
export function rangeTableProvider(start: bigint, end: bigint, step = 1n) {
  const range = bigintRange(start, end, step);
  const { count } = range;
  return {
    columns: [{ name: 'id', type: 'bigint', nullable: false }] as const,
    supportsPartitionTopN: true as const,
    supportsPartitionFilter: true as const,
    ...(count <= BigInt(Number.MAX_SAFE_INTEGER) ? { estimatedRows: Number(count) } : {}),
    async countRows({ signal }: { signal?: AbortSignal | undefined }) {
      signal?.throwIfAborted();
      return count;
    },
    aggregatePartitions(
      { columns, signal }: { columns: readonly unknown[]; signal?: AbortSignal | undefined },
      plan: PartitionAggregation,
    ): AsyncIterable<PartitionGroup> | undefined {
      if (plan.keys.length || plan.calls.some(call =>
        call.expression || (call.slot !== null &&
          (!Number.isInteger(call.slot) || call.slot < 0 || call.slot >= columns.length)) ||
        (call.slot === null && call.op !== 'count'))) return;
      const selected = rangeSlice(start, step, count, columns.length, plan.filter);
      if (!selected) { return; }
      const slices: { start: bigint; count: bigint }[] = [];
      for (const call of plan.calls) {
        const slice = call.filter
          ? rangeSlice(selected.start, step, selected.count, columns.length, call.filter) : selected;
        if (!slice) { return; }
        slices.push(slice);
      }
      return (async function* () {
        signal?.throwIfAborted();
        yield { keys: [], states: slices.map((slice, i) => plan.calls[i]!.op === 'count'
          ? { count: slice.count, total: 0n, low: 0n, high: 0n }
          : bigintRangeTotals(slice.start, step, slice.count)) };
      })();
    },
    async *scan({ columns, signal, partitionTopN }: {
      columns: readonly unknown[];
      signal?: AbortSignal | undefined;
      partitionTopN?: PartitionTopN | undefined;
    }): AsyncGenerator<ColumnarBatch<bigint>> {
      signal?.throwIfAborted();
      const first = partitionTopN?.keys[0];
      let selected = range;
      if (partitionTopN && first && Number.isSafeInteger(partitionTopN.capacity) &&
          partitionTopN.capacity >= 0 && partitionTopN.keys.every(key =>
            Number.isInteger(key.slot) && key.slot >= 0 && key.slot < columns.length &&
            (key.direction === 1 || key.direction === -1))) {
        const limit = BigInt(partitionTopN.capacity);
        const length = count < limit ? count : limit;
        const forward = (step > 0n) === (first.direction === 1);
        const base = forward || count === 0n ? start : start + (count - 1n) * step;
        const stride = forward ? step : -step;
        selected = bigintRange(base, base + length * stride, stride);
      }
      for await (const { rowCount, vectors } of selected.batches(signal)) {
        yield { rowCount, vectors: columns.map(() => vectors[0]!) };
      }
    },
  };
}
