import { invalidArgument } from './errors.js';
import type { PartitionVisitor } from './rows.js';

/** The serializable state of a numeric partition. */
export interface NumericStats {
  count: bigint;
  sum: number;
  mean: number;
  squaredDeviations: number;
  min: number;
  max: number;
}

/**
 * Produces one summary per partition using the online variance algorithm.
 * The function is self-contained so it can also run on a worker.
 */
export async function numericPartitionStats(
  visit: PartitionVisitor<number>,
): Promise<NumericStats> {
  let count = 0n;
  let sum = 0;
  let mean = 0;
  let squaredDeviations = 0;
  let min = Infinity;
  let max = -Infinity;
  await visit((value) => {
    if (typeof value !== 'number') throw new TypeError('Numeric actions require number values');
    count += 1n;
    sum += value;
    min = Math.min(min, value);
    max = Math.max(max, value);
    if (count === 1n) {
      mean = value;
      squaredDeviations = Number.isFinite(value) ? 0 : NaN;
    } else {
      const delta = value - mean;
      mean = Number.isFinite(delta) ? mean + delta / Number(count) : sum / Number(count);
      squaredDeviations += delta * (value - mean);
    }
  });
  return { count, sum, mean, squaredDeviations, min, max };
}

/** Count, sum, extrema, mean and variance of numeric values. */
export class StatCounter {
  #state: NumericStats = {
    count: 0n, sum: 0, mean: 0, squaredDeviations: 0, min: Infinity, max: -Infinity,
  };

  constructor(values: Iterable<number> = []) {
    for (const value of values) this.add(value);
  }

  add(value: number): this {
    if (typeof value !== 'number') throw invalidArgument('Statistics require number values');
    return this._merge({ count: 1n, sum: value, mean: value,
      squaredDeviations: Number.isFinite(value) ? 0 : NaN,
      min: value, max: value });
  }

  /** @internal */
  _merge(other: NumericStats): this {
    if (other.count === 0n) return this;
    const state = this.#state;
    if (state.count === 0n) {
      this.#state = { ...other };
      return this;
    }
    const count = state.count + other.count;
    const delta = other.mean - state.mean;
    const sum = state.sum + other.sum;
    const mean = Number.isFinite(delta)
      ? state.mean + delta * (Number(other.count) / Number(count))
      : sum / Number(count);
    const squaredDeviations = state.squaredDeviations + other.squaredDeviations +
      delta * delta * (Number(state.count) / Number(count)) * Number(other.count);
    this.#state = { count, sum, mean, squaredDeviations,
      min: Math.min(state.min, other.min), max: Math.max(state.max, other.max) };
    return this;
  }

  count(): bigint { return this.#state.count; }
  sum(): number { return this.#state.sum; }
  min(): number { return this.#state.min; }
  max(): number { return this.#state.max; }
  mean(): number { return this.#state.count === 0n ? NaN : this.#state.mean; }
  variance(): number {
    return this.#state.count === 0n ? NaN : this.#state.squaredDeviations / Number(this.#state.count);
  }
  sampleVariance(): number {
    return this.#state.count < 2n ? NaN :
      this.#state.squaredDeviations / Number(this.#state.count - 1n);
  }
  stdev(): number { return Math.sqrt(this.variance()); }
  sampleStdev(): number { return Math.sqrt(this.sampleVariance()); }
}
