import { invalidArgument } from './errors.js';
import { sortInterruptibly } from './execution/ranking.js';
import { taskCheckpoint } from './rows.js';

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
export async function replacementCounts(
  total: bigint, count: number, random: () => number, signal: AbortSignal,
): Promise<Map<bigint, number>> {
  const copies = new Map<bigint, number>();
  for (let i = 0; i < count; i++) {
    const checkpoint = taskCheckpoint(signal, i);
    if (checkpoint) await checkpoint;
    const position = randomBelow(random, total);
    copies.set(position, (copies.get(position) ?? 0) + 1);
  }
  return copies;
}

/** @internal */
export async function shuffleSample<T>(
  values: T[], random: () => number, signal: AbortSignal,
): Promise<T[]> {
  for (let i = values.length - 1; i > 0; i--) {
    const checkpoint = taskCheckpoint(signal, i);
    if (checkpoint) await checkpoint;
    const target = randomIndex(random, i + 1);
    [values[i], values[target]] = [values[target]!, values[i]!];
  }
  signal.throwIfAborted();
  return values;
}

/** Use the same draw and shuffle order as sampling a stream of input rows. */
export async function samplePositions(
  total: bigint, withReplacement: boolean, count: number, seed: number, signal: AbortSignal,
): Promise<bigint[]> {
  if (total === 0n) return [];
  const random = seededRandom(seed, 0);
  const positions: bigint[] = [];
  if (withReplacement) {
    const copies = await replacementCounts(total, count, random, signal);
    const ordered = await sortInterruptibly([...copies.keys()],
      (a, b) => a < b ? -1 : a > b ? 1 : 0, signal);
    for (const position of ordered) {
      const n = copies.get(position)!;
      for (let i = 0; i < n; i++) {
        const checkpoint = taskCheckpoint(signal, positions.length);
        if (checkpoint) await checkpoint;
        positions.push(position);
      }
    }
  } else {
    let tick = 0;
    const limit = BigInt(count);
    for (let position = 0n; position < total; position++) {
      const checkpoint = taskCheckpoint(signal, tick++);
      if (checkpoint) await checkpoint;
      if (position < limit) {
        positions.push(position);
      } else {
        const target = randomBelow(random, position + 1n);
        if (target < limit) positions[Number(target)] = position;
      }
    }
  }
  return shuffleSample(positions, random, signal);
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
