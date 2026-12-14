import { AsyncLocalStorage } from 'node:async_hooks';
import { SparkError } from './errors.js';
import { INTERNAL_FACTORY_TOKEN, isInternalFactoryToken } from './internal.js';
import type { SparkContext } from './context.js';
import type { RDD } from './rdd.js';

const taskContextStorage = new AsyncLocalStorage<TaskContext>();

export type MaybePromise<T> = T | Promise<T>;

export type SyncOrAsyncIterable<T> =
  | Iterable<T>
  | AsyncIterable<T>;

export interface TaskContextOptions {
  readonly jobId: number;
  readonly stageId: number;
  readonly partitionId: number;
  readonly attemptNumber: number;
  readonly signal: AbortSignal;
}

/** @internal */
export interface RemoteAccumulatorUpdate {
  readonly id: number;
  readonly kind: 'long' | 'double';
  readonly value: bigint | number;
}

/** @internal */
export interface TaskAccumulator {
  _combineTaskUpdate(existing: unknown, value: unknown): unknown;
  _commitTaskUpdate(update: unknown): void;
}

/** Execution details visible to callbacks running in a partition task. */
export class TaskContext {
  readonly jobId: number;
  readonly stageId: number;
  readonly partitionId: number;
  readonly attemptNumber: number;
  readonly signal: AbortSignal;
  readonly #accumulatorUpdates = new Map<TaskAccumulator, unknown>();
  readonly #remoteAccumulatorUpdates: RemoteAccumulatorUpdate[] = [];

  /** @internal */
  static _create(token: symbol, options: TaskContextOptions): TaskContext {
    if (!isInternalFactoryToken(token)) {
      throw new SparkError(
        'TASK_FAILED',
        'TaskContext instances are created by Spark tasks',
      );
    }
    return new TaskContext(token, options);
  }

  private constructor(token: symbol, options: TaskContextOptions) {
    if (!isInternalFactoryToken(token)) {
      throw new SparkError(
        'TASK_FAILED',
        'TaskContext instances are created by Spark tasks',
      );
    }
    this.jobId = options.jobId;
    this.stageId = options.stageId;
    this.partitionId = options.partitionId;
    this.attemptNumber = options.attemptNumber;
    this.signal = options.signal;
  }

  static get(): TaskContext {
    const taskContext = taskContextStorage.getStore();
    if (taskContext === undefined) {
      throw new SparkError('TASK_FAILED', 'TaskContext is only available inside a task');
    }
    return taskContext;
  }

  static getOptional(): TaskContext | undefined {
    return taskContextStorage.getStore();
  }

  /** @internal */
  static run<T>(taskContext: TaskContext, callback: () => T): T {
    return taskContextStorage.run(taskContext, callback);
  }

  isInterrupted(): boolean {
    return this.signal.aborted;
  }

  /** @internal */
  _recordAccumulatorUpdate(accumulator: TaskAccumulator, value: unknown): void {
    const existing = this.#accumulatorUpdates.get(accumulator);
    this.#accumulatorUpdates.set(
      accumulator,
      accumulator._combineTaskUpdate(existing, value),
    );
  }

  /** @internal */
  _getAccumulatorUpdate(accumulator: TaskAccumulator): unknown {
    return this.#accumulatorUpdates.get(accumulator);
  }

  /** @internal */
  _recordRemoteAccumulatorUpdate(
    id: number,
    kind: RemoteAccumulatorUpdate['kind'],
    value: bigint | number,
  ): void {
    this.#remoteAccumulatorUpdates.push({ id, kind, value });
  }

  /** @internal */
  _getRemoteAccumulatorUpdates(): readonly RemoteAccumulatorUpdate[] {
    return this.#remoteAccumulatorUpdates;
  }

  /** @internal */
  _commitAccumulatorUpdates(): void {
    for (const [accumulator, update] of this.#accumulatorUpdates) {
      accumulator._commitTaskUpdate(update);
    }
    this.#accumulatorUpdates.clear();
  }
}

/** Shared state for all partition tasks that belong to one action. */
export class EvaluationContext {
  readonly sparkContext: SparkContext;
  readonly signal: AbortSignal;
  readonly jobId: number;
  readonly #parallelism: number;
  readonly #maxFailures: number;
  readonly #stageForRDD: (rddId: number) => number | undefined;
  readonly #onTaskFailure: (error: unknown) => void;
  readonly #shared = new Map<unknown, Promise<unknown>>();
  readonly #cleanup = new Map<unknown, () => MaybePromise<void>>();
  #cleaned = false;

  constructor(
    sparkContext: SparkContext,
    jobId: number,
    signal: AbortSignal,
    options: {
      readonly parallelism: number;
      readonly maxFailures: number;
      readonly stageForRDD?: (rddId: number) => number | undefined;
      readonly onTaskFailure: (error: unknown) => void;
    },
  ) {
    this.sparkContext = sparkContext;
    this.jobId = jobId;
    this.signal = signal;
    this.#parallelism = options.parallelism;
    this.#maxFailures = options.maxFailures;
    this.#stageForRDD = options.stageForRDD ?? (() => undefined);
    this.#onTaskFailure = options.onTaskFailure;
  }

  async collectPartitions<T>(
    rdd: RDD<T>,
    partitionIds: readonly number[] = Array.from(
      { length: rdd.numPartitions },
      (_, index) => index,
    ),
  ): Promise<T[][]> {
    return this.runPartitions(
      rdd,
      (_partitionId, values) => collectAsync(values, this.signal),
      partitionIds,
    );
  }

  async runPartitions<T, U>(
    rdd: RDD<T>,
    process: (
      partitionId: number,
      values: AsyncIterable<T>,
    ) => MaybePromise<U>,
    partitionIds: readonly number[] = Array.from(
      { length: rdd.numPartitions },
      (_, index) => index,
    ),
  ): Promise<U[]> {
    const stageId = this.#stageForRDD(rdd.id) ??
      TaskContext.getOptional()?.stageId ?? 0;
    return this.runTasks(
      partitionIds,
      (partitionId) => process(
        partitionId,
        rdd.computePartition(partitionId, this),
      ),
      stageId,
    );
  }

  async runTasks<U>(
    partitionIds: readonly number[],
    process: (partitionId: number) => MaybePromise<U>,
    stageId = TaskContext.getOptional()?.stageId ?? 0,
  ): Promise<U[]> {
    const results = new Array<U>(partitionIds.length);
    let nextTask = 0;
    let firstError: unknown;
    let failed = false;

    const runWorker = async (): Promise<void> => {
      while (!this.signal.aborted && !failed) {
        const resultIndex = nextTask;
        nextTask += 1;
        const partitionId = partitionIds[resultIndex];
        if (partitionId === undefined) return;
        try {
          results[resultIndex] = await executeTaskWithRetries({
            jobId: this.jobId,
            stageId,
            partitionId,
            maxFailures: this.#maxFailures,
            signal: this.signal,
            run: () => process(partitionId),
          });
        } catch (error) {
          if (!failed) {
            firstError = error;
            failed = true;
            this.#onTaskFailure(error);
          }
          return;
        }
      }
    };

    const workerCount = Math.min(this.#parallelism, partitionIds.length);
    await Promise.all(
      Array.from({ length: workerCount }, () => runWorker()),
    );
    if (failed) throw firstError;
    this.signal.throwIfAborted();
    return results;
  }

  stageIdFor(rddId: number): number | undefined {
    return this.#stageForRDD(rddId);
  }

  registerCleanup(key: unknown, cleanup: () => MaybePromise<void>): void {
    if (this.#cleaned) return;
    if (!this.#cleanup.has(key)) this.#cleanup.set(key, cleanup);
  }

  async cleanup(): Promise<void> {
    if (this.#cleaned) return;
    this.#cleaned = true;
    const callbacks = [...this.#cleanup.values()];
    this.#cleanup.clear();
    await Promise.allSettled(callbacks.map((callback) => Promise.resolve().then(callback)));
  }

  getOrCreate<T>(key: unknown, create: () => Promise<T>): Promise<T> {
    const existing = this.#shared.get(key);
    if (existing !== undefined) return existing as Promise<T>;

    const pending = Promise.resolve().then(create);
    this.#shared.set(key, pending);
    void pending.catch(() => {
      if (this.#shared.get(key) === pending) this.#shared.delete(key);
    });
    return pending;
  }
}

export async function* iterate<T>(
  values: SyncOrAsyncIterable<T>,
): AsyncGenerator<T, void, unknown> {
  if (Symbol.asyncIterator in Object(values)) {
    for await (const value of values as AsyncIterable<T>) yield value;
  } else {
    yield* values as Iterable<T>;
  }
}

export async function collectAsync<T>(
  values: AsyncIterable<T>,
  signal?: AbortSignal,
): Promise<T[]> {
  const result: T[] = [];
  const iterator = values[Symbol.asyncIterator]();
  let completed = false;
  try {
    for (;;) {
      signal?.throwIfAborted();
      const next = await nextWithSignal(iterator, signal);
      if (next.done) {
        completed = true;
        return result;
      }
      signal?.throwIfAborted();
      result.push(next.value);
    }
  } finally {
    if (!completed) {
      if (signal?.aborted) {
        closeIteratorWithoutWaiting(iterator);
      } else {
        await iterator.return?.();
      }
    }
  }
}

export function nextWithSignal<T>(
  iterator: AsyncIterator<T>,
  signal?: AbortSignal,
): Promise<IteratorResult<T>> {
  if (signal === undefined) return Promise.resolve().then(() => iterator.next());
  signal.throwIfAborted();

  return new Promise<IteratorResult<T>>((resolve, reject) => {
    const cleanup = (): void => signal.removeEventListener('abort', onAbort);
    const onAbort = (): void => {
      cleanup();
      reject(signal.reason);
    };
    signal.addEventListener('abort', onAbort, { once: true });
    Promise.resolve().then(() => iterator.next()).then(
      (result) => {
        cleanup();
        resolve(result);
      },
      (error: unknown) => {
        cleanup();
        reject(error);
      },
    );
    if (signal.aborted) onAbort();
  });
}

export async function executeTaskWithRetries<T>(options: {
  readonly jobId: number;
  readonly stageId: number;
  readonly partitionId: number;
  readonly maxFailures: number;
  readonly signal: AbortSignal;
  readonly run: (taskContext: TaskContext) => MaybePromise<T>;
}): Promise<T> {
  for (let attemptNumber = 0;
    attemptNumber < options.maxFailures;
    attemptNumber += 1) {
    options.signal.throwIfAborted();
    const taskContext = TaskContext._create(INTERNAL_FACTORY_TOKEN, {
      jobId: options.jobId,
      stageId: options.stageId,
      partitionId: options.partitionId,
      attemptNumber,
      signal: options.signal,
    });
    try {
      const result = await waitWithSignal(
        TaskContext.run(taskContext, () => options.run(taskContext)),
        options.signal,
      );
      options.signal.throwIfAborted();
      taskContext._commitAccumulatorUpdates();
      return result;
    } catch (error) {
      if (error instanceof SparkError && error.code === 'INVALID_ARGUMENT') {
        throw error;
      }
      if (options.signal.aborted || attemptNumber + 1 >= options.maxFailures) {
        throw error;
      }
    }
  }
  throw new Error('Task retry loop ended without a result');
}

function waitWithSignal<T>(
  value: MaybePromise<T>,
  signal: AbortSignal,
): Promise<T> {
  const pending = Promise.resolve(value);
  return new Promise<T>((resolve, reject) => {
    const cleanup = (): void => signal.removeEventListener('abort', onAbort);
    const onAbort = (): void => {
      cleanup();
      reject(signal.reason);
    };
    signal.addEventListener('abort', onAbort, { once: true });
    pending.then(
      (result) => {
        cleanup();
        resolve(result);
      },
      (error: unknown) => {
        cleanup();
        reject(error);
      },
    );
    if (signal.aborted) onAbort();
  });
}

function closeIteratorWithoutWaiting<T>(iterator: AsyncIterator<T>): void {
  try {
    void Promise.resolve(iterator.return?.()).catch(() => undefined);
  } catch {
    // An aborted task must not wait for asynchronous iterator cleanup.
  }
}
