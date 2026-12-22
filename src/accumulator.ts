import { invalidArgument } from './errors.js';
import { TaskContext } from './execution.js';

interface LongTaskUpdate {
  readonly sum: bigint;
  readonly count: bigint;
}

interface DoubleTaskUpdate {
  readonly sum: number;
  readonly count: bigint;
}

/** A retry-safe sum accumulator for signed 64-bit integer values. */
export class LongAccumulator {
  readonly name: string | undefined;
  #sum = 0n;
  #count = 0n;

  constructor(name?: string) {
    if (name !== undefined && name.trim().length === 0) {
      throw invalidArgument('Accumulator name must not be empty');
    }
    this.name = name;
  }

  value(): bigint {
    return this.sum();
  }

  sum(): bigint {
    return this.#taskUpdate()?.sum ?? this.#sum;
  }

  count(): bigint {
    return this.#taskUpdate()?.count ?? this.#count;
  }

  avg(): number {
    return Number(this.sum()) / Number(this.count());
  }

  isZero(): boolean {
    return this.count() === 0n && this.sum() === 0n;
  }

  add(value: bigint | number): void {
    const amount = toLong(value);
    const taskContext = TaskContext.getOptional();
    if (taskContext === undefined) {
      this.#apply(amount, 1n);
    } else {
      taskContext._recordAccumulatorUpdate(this, amount);
    }
  }

  /** @internal */
  _combineTaskUpdate(existing: unknown, value: unknown, count: bigint): unknown {
    const previous = existing as LongTaskUpdate | undefined;
    const amount = value as bigint;
    return {
      sum: BigInt.asIntN(64, (previous?.sum ?? 0n) + amount),
      count: BigInt.asIntN(64, (previous?.count ?? 0n) + count),
    } satisfies LongTaskUpdate;
  }

  reset(): void {
    if (TaskContext.getOptional() !== undefined) {
      throw invalidArgument('An accumulator can only be reset outside a task');
    }
    this.#sum = 0n;
    this.#count = 0n;
  }

  /** @internal */
  _commitTaskUpdate(update: unknown): void {
    const taskUpdate = update as LongTaskUpdate;
    this.#apply(taskUpdate.sum, taskUpdate.count);
  }

  #apply(sum: bigint, count: bigint): void {
    this.#sum = BigInt.asIntN(64, this.#sum + sum);
    this.#count = BigInt.asIntN(64, this.#count + count);
  }

  #taskUpdate(): LongTaskUpdate | undefined {
    return TaskContext.getOptional()?._getAccumulatorUpdate(this) as
      LongTaskUpdate | undefined;
  }
}

/** A retry-safe sum accumulator for floating-point values. */
export class DoubleAccumulator {
  readonly name: string | undefined;
  #sum = 0;
  #count = 0n;

  constructor(name?: string) {
    if (name !== undefined && name.trim().length === 0) {
      throw invalidArgument('Accumulator name must not be empty');
    }
    this.name = name;
  }

  value(): number {
    return this.sum();
  }

  sum(): number {
    return this.#taskUpdate()?.sum ?? this.#sum;
  }

  count(): bigint {
    return this.#taskUpdate()?.count ?? this.#count;
  }

  avg(): number {
    return this.sum() / Number(this.count());
  }

  isZero(): boolean {
    return this.count() === 0n && this.sum() === 0;
  }

  add(value: number): void {
    if (typeof value !== 'number') {
      throw invalidArgument('DoubleAccumulator values must be numbers');
    }
    const taskContext = TaskContext.getOptional();
    if (taskContext === undefined) {
      this.#apply(value, 1n);
    } else {
      taskContext._recordAccumulatorUpdate(this, value);
    }
  }

  /** @internal */
  _combineTaskUpdate(existing: unknown, value: unknown, count: bigint): unknown {
    const previous = existing as DoubleTaskUpdate | undefined;
    const amount = value as number;
    return {
      sum: (previous?.sum ?? 0) + amount,
      count: BigInt.asIntN(64, (previous?.count ?? 0n) + count),
    } satisfies DoubleTaskUpdate;
  }

  reset(): void {
    if (TaskContext.getOptional() !== undefined) {
      throw invalidArgument('An accumulator can only be reset outside a task');
    }
    this.#sum = 0;
    this.#count = 0n;
  }

  /** @internal */
  _commitTaskUpdate(update: unknown): void {
    const taskUpdate = update as DoubleTaskUpdate;
    this.#apply(taskUpdate.sum, taskUpdate.count);
  }

  #apply(sum: number, count: bigint): void {
    this.#sum += sum;
    this.#count = BigInt.asIntN(64, this.#count + count);
  }

  #taskUpdate(): DoubleTaskUpdate | undefined {
    return TaskContext.getOptional()?._getAccumulatorUpdate(this) as
      DoubleTaskUpdate | undefined;
  }
}

function toLong(value: bigint | number): bigint {
  if (typeof value === 'bigint') return BigInt.asIntN(64, value);
  if (!Number.isSafeInteger(value)) {
    throw invalidArgument('LongAccumulator values must be safe integers or bigint values');
  }
  return BigInt.asIntN(64, BigInt(value));
}
