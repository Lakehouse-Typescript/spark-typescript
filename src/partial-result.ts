import { invalidArgument } from './errors.js';

/** An estimate with a confidence interval. */
export interface BoundedDouble {
  readonly mean: number;
  readonly confidence: number;
  readonly low: number;
  readonly high: number;
}

/** The initial estimate and the eventual result of an approximate action. */
export class PartialResult<T> {
  readonly #final: Promise<T>;

  private constructor(
    readonly initialValue: T,
    readonly isInitialValueFinal: boolean,
    final: Promise<T>,
  ) {
    this.#final = final;
    void final.catch(() => undefined);
  }

  /** @internal */
  static _create<T>(initial: T, complete: boolean, final: Promise<T>): PartialResult<T> {
    return new PartialResult(initial, complete, final);
  }

  getFinalValue(): Promise<T> {
    return this.#final;
  }
}

/** @internal */
export async function partialResult<T>(
  timeoutMs: number,
  confidence: number,
  run: () => Promise<unknown>,
  snapshot: (complete: boolean) => T,
): Promise<PartialResult<T>> {
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 2_147_483_647) {
    throw invalidArgument('Approximate action timeout must be between 0 and 2147483647 milliseconds');
  }
  if (!Number.isFinite(confidence) || confidence < 0 || confidence > 1) {
    throw invalidArgument('Approximate action confidence must be between 0 and 1');
  }
  const final = run().then(() => snapshot(true));
  void final.catch(() => undefined);
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<false>((resolve) => {
    timer = setTimeout(() => resolve(false), timeoutMs);
  });
  try {
    const complete = await Promise.race([final.then(() => true), timeout]);
    return PartialResult._create(complete ? await final : snapshot(false), complete, final);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

/** @internal */
export function boundedCount(
  observed: bigint,
  completed: number,
  total: number,
  confidence: number,
): BoundedDouble {
  const count = Number(observed);
  if (completed === total) return { mean: count, confidence: 1, low: count, high: count };
  if (completed === 0 || observed === 0n) {
    return { mean: 0, confidence: 0, low: 0, high: Infinity };
  }
  const fraction = completed / total;
  const remaining = count * (1 - fraction) / fraction;
  if (!Number.isFinite(remaining) || confidence === 1) {
    return { mean: count / fraction, confidence, low: count, high: Infinity };
  }
  const tail = (1 - confidence) / 2;
  return {
    mean: count / fraction,
    confidence,
    low: count + poissonQuantile(remaining, tail),
    high: count + poissonQuantile(remaining, 1 - tail),
  };
}

function poissonQuantile(mean: number, probability: number): number {
  if (mean === 0 || probability <= 0) return 0;
  if (probability >= 1) return Infinity;
  if (mean > 1_000_000) {
    const z = probability < 0.5
      ? normalQuantile(probability)
      : -normalQuantile(1 - probability);
    return Math.max(0, Math.floor(mean + Math.sqrt(mean) * z + (z * z - 1) / 6 + 0.5));
  }

  // Relative probabilities around the mode avoid underflow for large means.
  const mode = Math.floor(mean);
  const lower: number[] = [];
  const upper: number[] = [];
  let weight = 1;
  let total = 1;
  for (let value = mode; value > 0;) {
    weight *= value-- / mean;
    lower.push(weight);
    total += weight;
    if (weight < 1e-22) break;
  }
  weight = 1;
  for (let value = mode + 1;; value += 1) {
    weight *= mean / value;
    upper.push(weight);
    total += weight;
    if (weight < 1e-22) break;
  }
  const target = probability * total;
  let accumulated = 0;
  for (let index = lower.length - 1; index >= 0; index -= 1) {
    accumulated += lower[index]!;
    if (accumulated >= target) return mode - index - 1;
  }
  accumulated += 1;
  if (accumulated >= target) return mode;
  for (let index = 0; index < upper.length; index += 1) {
    accumulated += upper[index]!;
    if (accumulated >= target) return mode + index + 1;
  }
  return mode + upper.length;
}

function normalQuantile(probability: number): number {
  const a = [-39.6968302866538, 220.946098424521, -275.928510446969,
    138.357751867269, -30.6647980661472, 2.50662827745924];
  const b = [-54.4760987982241, 161.585836858041, -155.698979859887,
    66.8013118877197, -13.2806815528857];
  const c = [-0.00778489400243029, -0.322396458041136, -2.40075827716184,
    -2.54973253934373, 4.37466414146497, 2.93816398269878];
  const d = [0.00778469570904146, 0.32246712907004, 2.445134137143,
    3.75440866190742];
  const polynomial = (coefficients: readonly number[], x: number): number =>
    coefficients.reduce((value, coefficient) => value * x + coefficient, 0);
  if (probability < 0.02425) {
    const q = Math.sqrt(-2 * Math.log(probability));
    return polynomial(c, q) / (polynomial(d, q) * q + 1);
  }
  const q = probability - 0.5;
  const r = q * q;
  return polynomial(a, r) * q / (polynomial(b, r) * r + 1);
}
