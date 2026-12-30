import { invalidArgument, SparkError } from './errors.js';

/** The mean and sum of squared deviations are in units of scale and scale². */
interface NumericStats {
  count: bigint;
  sum: number;
  sumScale: number;
  scaledSum: number;
  sumCorrection: number;
  min: number;
  max: number;
  scale: number;
  mean: number;
  correction: number;
  squaredDeviations: number;
}

/** Keep the online update and partition merge together for local and remote tasks. */
export function numericSummary() {
  const state: NumericStats = {
    count: 0n, sum: 0, sumScale: 1, scaledSum: 0, sumCorrection: 0,
    min: Infinity, max: -Infinity, scale: 0,
    mean: 0, correction: 0, squaredDeviations: 0,
  };

  // Power-of-two scaling keeps finite differences and their squares in range.
  // A scale of zero means the summary has seen only zeros or non-finite values.
  function rescale(scale: number): void {
    if (state.scale !== 0) {
      const ratio = state.scale / scale;
      state.mean *= ratio;
      state.correction *= ratio;
      state.squaredDeviations *= ratio * ratio;
    }
    state.scale = scale;
  }

  // Keep a compensated total for the mean. Halve both operands only when
  // their sum would overflow, so a later cancellation can recover small values.
  function addToTotal(value: number, units = 1): void {
    let previous = state.scaledSum;
    if (units > state.sumScale) {
      const ratio = state.sumScale / units;
      previous *= ratio;
      state.sumCorrection *= ratio;
      state.sumScale = units;
    } else if (units < state.sumScale) {
      value *= units / state.sumScale;
    }
    let sum = previous + value;
    if (!Number.isFinite(sum) && Number.isFinite(previous) && Number.isFinite(value)) {
      previous /= 2;
      value /= 2;
      state.sumCorrection /= 2;
      state.sumScale *= 2;
      sum = previous + value;
    }
    state.sumCorrection += Math.abs(previous) >= Math.abs(value)
      ? (previous - sum) + value : (value - sum) + previous;
    state.scaledSum = sum;
  }

  function combine(mean: number, correction: number, squares: number, count: bigint): void {
    const previous = state.count;
    state.count += count;
    if (!Number.isFinite(mean) || !Number.isFinite(state.mean)) {
      state.mean += mean;
      state.correction = 0;
      state.squaredDeviations = NaN;
      return;
    }
    const delta = (mean - state.mean) + (correction - state.correction);
    const increment = delta * Number(count) / Number(state.count);
    state.squaredDeviations += squares + delta * increment * Number(previous);

    // Keep the part of the mean update lost to rounding for the next difference.
    const shift = increment + state.correction;
    const next = state.mean + shift;
    state.correction = Math.abs(state.mean) >= Math.abs(shift)
      ? (state.mean - next) + shift : (shift - next) + state.mean;
    state.mean = next;
  }

  function add(value: number): void {
    if (typeof value !== 'number') throw new TypeError('Numeric actions require number values');
    state.sum += value;
    addToTotal(value);
    state.min = Math.min(state.min, value);
    state.max = Math.max(state.max, value);
    const magnitude = Math.abs(value);
    if (magnitude > state.scale * 2 && Number.isFinite(magnitude)) {
      rescale(2 ** Math.min(1023, Math.floor(Math.log2(magnitude))));
    }
    combine(value / (state.scale || 1), 0, 0, 1n);
  }

  function merge(other: NumericStats): void {
    if (other.count === 0n) return;
    if (state.count === 0n) {
      Object.assign(state, other);
      return;
    }
    state.sum += other.sum;
    addToTotal(other.scaledSum, other.sumScale);
    state.sumCorrection += other.sumCorrection * (other.sumScale / state.sumScale);
    state.min = Math.min(state.min, other.min);
    state.max = Math.max(state.max, other.max);
    if (other.scale > state.scale) rescale(other.scale);
    const ratio = other.scale === 0 ? 1 : other.scale / state.scale;
    combine(other.mean * ratio, other.correction * ratio,
      other.squaredDeviations * ratio * ratio, other.count);
  }

  return { state, add, merge };
}

const floatBits = new DataView(new ArrayBuffer(8));

// A finite double is an integer multiple of Number.MIN_VALUE, including subnormals.
function binaryUnits(value: number): bigint {
  floatBits.setFloat64(0, Math.abs(value));
  const bits = floatBits.getBigUint64(0);
  const exponent = bits >> 52n;
  const hidden = 1n << 52n;
  const units = exponent === 0n ? bits : (hidden | (bits & (hidden - 1n))) << (exponent - 1n);
  return value < 0 ? -units : units;
}

// Round once after division. Rounding the total first can put the mean
// outside the input range, even when every observation is a safe integer.
function compensatedMean({ scaledSum, sumCorrection, sumScale, count }: NumericStats): number {
  const total = scaledSum + sumCorrection;
  if (sumScale === 1 && count <= BigInt(Number.MAX_SAFE_INTEGER) &&
      total - scaledSum === sumCorrection && total - sumCorrection === scaledSum) {
    return total / Number(count);
  }
  const units = (binaryUnits(scaledSum) + binaryUnits(sumCorrection)) * BigInt(sumScale);
  const magnitude = units < 0n ? -units : units;
  // Keep 53 significant bits, rounding ties to even at the final spacing.
  const shift = Math.max(0, (magnitude / count).toString(2).length - 53);
  const divisor = count << BigInt(shift);
  let rounded = magnitude / divisor;
  const twiceRemainder = 2n * (magnitude % divisor);
  if (twiceRemainder > divisor || (twiceRemainder === divisor && rounded % 2n === 1n)) {
    rounded++;
  }
  return (units < 0n ? -1 : 1) * Number(rounded) * 2 ** (shift - 1074);
}

/** Count, sum, extrema, mean and variance of numeric values. */
export class StatCounter {
  readonly #summary = numericSummary();
  readonly #state = this.#summary.state;
  #rangeMean: number | undefined;

  constructor(values: Iterable<number> = []) {
    for (const value of values) this.add(value);
  }

  /** @internal */
  static _fromRange(start: bigint, step: bigint, count: bigint): StatCounter {
    const result = new StatCounter();
    if (count === 0n) return result;
    const state = result.#state;
    const last = start + (count - 1n) * step;
    const twiceMean = start + last;
    const total = count * twiceMean / 2n;
    state.count = count;
    state.min = Number(step > 0n ? start : last);
    state.max = Number(step > 0n ? last : start);
    state.sum = state.scaledSum = Number(total);
    state.sumCorrection = Number(total - BigInt(state.sum));

    // Use the midpoint directly to avoid rounding the total before division.
    // Keep the lost half-unit for subsequent add() calls.
    state.scale = start === 0n && count === 1n ? 0 : 1;
    state.mean = Number(twiceMean) / 2;
    result.#rangeMean = state.mean;
    state.correction = Number(twiceMean - BigInt(2 * state.mean)) / 2;
    // M2 = step² * n(n-1)(n+1) / 12. Three consecutive integers
    // contain a multiple of three, leaving only an exact binary shift.
    state.squaredDeviations = Number(step * step * count * (count - 1n) * (count + 1n) / 3n) / 4;
    return result;
  }

  add(value: number): this {
    if (typeof value !== 'number') throw invalidArgument('Statistics require number values');
    this.#rangeMean = undefined;
    this.#summary.add(value);
    return this;
  }

  /** @internal */
  _merge(other: NumericStats): this {
    if (typeof other?.count !== 'bigint' || other.count < 0n ||
      typeof other.min !== 'number' || typeof other.max !== 'number' ||
      typeof other.sum !== 'number' || typeof other.sumCorrection !== 'number' ||
      typeof other.scaledSum !== 'number' || !Number.isInteger(other.sumScale) || other.sumScale < 1 ||
      typeof other.mean !== 'number' || typeof other.correction !== 'number' ||
      !Number.isFinite(other.scale) || other.scale < 0 || typeof other.squaredDeviations !== 'number') {
      throw new SparkError('TASK_FAILED', 'Invalid partition statistics');
    }
    if (other.count > 0n) this.#rangeMean = undefined;
    this.#summary.merge(other);
    return this;
  }

  count(): bigint { return this.#state.count; }
  sum(): number { return this.#state.sum; }
  min(): number { return this.#state.min; }
  max(): number { return this.#state.max; }
  mean(): number {
    if (this.#rangeMean !== undefined) return this.#rangeMean;
    const { count, scaledSum, min, max } = this.#state;
    if (count === 0n) return NaN;
    if (min === max) return min;
    if (!Number.isFinite(scaledSum)) return scaledSum;
    return compensatedMean(this.#state);
  }
  #moment(sample: boolean, root: boolean): number {
    const { count, scale, squaredDeviations } = this.#state;
    const divisor = sample ? count - 1n : count;
    if (divisor <= 0n) return NaN;
    const variance = squaredDeviations / Number(divisor);
    // Take the root before restoring units so a representable deviation stays finite.
    if (!root) {
      return variance * scale * scale;
    }
    const deviation = Math.sqrt(variance) * scale;
    // The population deviation cannot exceed the largest absolute observation.
    // Restoring units can round it up to Infinity at Number.MAX_VALUE.
    return sample ? deviation : Math.min(deviation, Math.max(Math.abs(this.min()), Math.abs(this.max())));
  }
  variance(): number { return this.#moment(false, false); }
  sampleVariance(): number { return this.#moment(true, false); }
  stdev(): number { return this.#moment(false, true); }
  sampleStdev(): number { return this.#moment(true, true); }
}
