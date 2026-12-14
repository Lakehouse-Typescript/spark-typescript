import { invalidArgument } from './errors.js';

/** @internal */
export function seededRandom(seed: number, partitionId: number): () => number {
  const unsignedSeed = BigInt(seed);
  const low = Number(BigInt.asUintN(32, unsignedSeed));
  const high = Number(BigInt.asUintN(32, unsignedSeed >> 32n));
  let state = (
    Math.imul(low, 0x9e3779b1) ^
    Math.imul(high, 0x85ebca6b) ^
    Math.imul(partitionId + 1, 0xc2b2ae35)
  ) >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let value = state;
    value = Math.imul(value ^ (value >>> 15), value | 1);
    value ^= value + Math.imul(value ^ (value >>> 7), value | 61);
    return ((value ^ (value >>> 14)) >>> 0) / 4_294_967_296;
  };
}

/** @internal */
export function randomIndex(random: () => number, length: number): number {
  return Number(randomBelow(random, BigInt(length)));
}

/** @internal */
export function randomBelow(random: () => number, limit: bigint): bigint {
  if (limit <= 1n) return 0n;
  const bits = (limit - 1n).toString(2).length;
  for (;;) {
    let candidate = 0n;
    let remaining = bits;
    while (remaining > 0) {
      const width = Math.min(remaining, 32);
      const word = BigInt(Math.floor(random() * 4_294_967_296));
      candidate = (candidate << BigInt(width)) |
        (word & ((1n << BigInt(width)) - 1n));
      remaining -= width;
    }
    if (candidate < limit) return candidate;
  }
}

/** @internal */
export function poissonSample(mean: number, random: () => number): number {
  if (mean <= 0) return 0;
  let count = 0;
  let remaining = mean;
  while (remaining > 30) {
    count += poissonSampleSmall(30, random);
    remaining -= 30;
  }
  return count + poissonSampleSmall(remaining, random);
}

/** @internal */
export function validateSampleFraction(
  withReplacement: boolean,
  fraction: number,
  method = 'sample()',
): void {
  if (!Number.isFinite(fraction) || fraction < 0 ||
    (!withReplacement && fraction > 1)) {
    throw invalidArgument(
      `${method} requires a finite non-negative fraction and a maximum of 1 without replacement`,
    );
  }
  if (withReplacement && fraction > Number.MAX_SAFE_INTEGER) {
    throw invalidArgument(
      `${method} fraction exceeds the safe sample multiplicity range`,
    );
  }
}

function poissonSampleSmall(mean: number, random: () => number): number {
  if (mean <= 0) return 0;
  const limit = Math.exp(-mean);
  let product = 1;
  let count = 0;
  do {
    count += 1;
    product *= random();
  } while (product > limit);
  return count - 1;
}
