const precision = 10;
const registerCount = 1 << precision;
const indexMask = BigInt(registerCount - 1);
const bitMask = (1n << 64n) - 1n;
const encoder = new TextEncoder();
const alpha = 0.7213 / (1 + 1.079 / registerCount);

export interface ApproximateDistinctState {
  registers?: Uint8Array;
}

function hash64(key: string): bigint {
  const bytes = encoder.encode(key);
  let hash = 0xcbf29ce484222325n;
  for (const byte of bytes) {
    hash = ((hash ^ BigInt(byte)) * 0x100000001b3n) & bitMask;
  }
  hash ^= hash >> 30n;
  hash = (hash * 0xbf58476d1ce4e5b9n) & bitMask;
  hash ^= hash >> 27n;
  hash = (hash * 0x94d049bb133111ebn) & bitMask;
  return hash ^ (hash >> 31n);
}

function registerIndex(hash: bigint): number {
  return Number(hash & indexMask);
}

function registerRank(hash: bigint): number {
  const remaining = hash >> BigInt(precision);
  let rank = 1;
  const bits = 64 - precision;
  for (let offset = bits - 1; offset >= 0; offset--) {
    if (((remaining >> BigInt(offset)) & 1n) !== 0n) {
      break;
    }
    rank++;
  }
  return rank;
}

function estimate(registers: Uint8Array): bigint {
  let harmonic = 0;
  let zeroes = 0;
  for (const value of registers) {
    harmonic += 2 ** -value;
    zeroes += Number(value === 0);
  }
  let estimate = alpha * registerCount * registerCount / harmonic;
  if (estimate <= 2.5 * registerCount && zeroes > 0) {
    estimate = registerCount * Math.log(registerCount / zeroes);
  }
  return BigInt(Math.round(Math.max(0, estimate)));
}

function requireValue(value: number | undefined, message: string): number {
  if (value === undefined) throw new RangeError(message);
  return value;
}

export function approximateDistinctKernel<Value>(
  keyPart: (value: Value) => string,
  precomputedEstimate?: number,
): {
  create(): ApproximateDistinctState;
  add(state: ApproximateDistinctState, value: Value | null, other: unknown,
    memory?: { adjust(bytes: number): void }): void;
  merge(left: ApproximateDistinctState, right: ApproximateDistinctState): ApproximateDistinctState;
  finish(state: ApproximateDistinctState): bigint;
} {
  const known = precomputedEstimate === undefined ||
      !Number.isFinite(precomputedEstimate) || precomputedEstimate < 0
    ? undefined
    : BigInt(Math.round(precomputedEstimate));
  return {
    create: () => ({}),
    add(state, value, _other, memory) {
      if (value === null || known !== undefined) {
        return;
      }
      let registers = state.registers;
      if (!registers) {
        memory?.adjust(registerCount);
        registers = new Uint8Array(registerCount);
        state.registers = registers;
      }
      const hash = hash64(keyPart(value));
      const index = registerIndex(hash);
      const rank = registerRank(hash);
      const previous = requireValue(
        registers[index], 'Missing approximate distinct register',
      );
      if (rank > previous) {
        registers[index] = rank;
      }
    },
    merge(left, right) {
      if (known !== undefined) {
        return {};
      }
      const leftRegisters = left.registers;
      const rightRegisters = right.registers;
      if (!leftRegisters && !rightRegisters) {
        return {};
      }
      if (!leftRegisters) {
        const registers = rightRegisters;
        return registers ? { registers: registers.slice() } : {};
      }
      if (!rightRegisters) {
        return { registers: leftRegisters.slice() };
      }
      const registers = leftRegisters.slice();
      for (let index = 0; index < registerCount; index++) {
        registers[index] = Math.max(
          requireValue(
            registers[index], 'Missing approximate distinct register',
          ),
          requireValue(
            rightRegisters[index], 'Missing approximate distinct register',
          ),
        );
      }
      return { registers };
    },
    finish(state) {
      if (known !== undefined) {
        return known;
      }
      return state.registers ? estimate(state.registers) : 0n;
    },
  };
}
