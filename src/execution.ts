import { AsyncLocalStorage } from 'node:async_hooks';
import { invalidArgument, SparkError } from './errors.js';
import { INTERNAL_FACTORY_TOKEN, isInternalFactoryToken } from './internal.js';
import type { SparkContext } from './context.js';
import type { RDD } from './rdd.js';

const taskContextStorage = new AsyncLocalStorage<TaskContext>();
const taskSlotStorage = new AsyncLocalStorage<TaskSlot>();

export type MaybePromise<T> = T | Promise<T>;

export type SyncOrAsyncIterable<T> =
  | Iterable<T>
  | AsyncIterable<T>;

interface TaskExecutionOptions<T> {
  readonly jobId: number;
  readonly stageId: number;
  readonly partitionId: number;
  readonly maxFailures: number;
  readonly signal: AbortSignal;
  readonly run: (taskContext: TaskContext) => MaybePromise<T>;
}

interface TaskWaiter {
  readonly signal: AbortSignal;
  readonly resolve: () => void;
  readonly onAbort: () => void;
}

/** Shares task slots across jobs and lets nested tasks run without deadlocking. */
export class TaskScheduler {
  readonly #waiters: TaskWaiter[] = [];
  #available: number;

  constructor(parallelism: number) {
    if (!Number.isSafeInteger(parallelism) || parallelism < 1) {
      throw invalidArgument('Task parallelism must be a positive safe integer');
    }
    this.#available = parallelism;
  }

  async run<T>(signal: AbortSignal, work: () => Promise<T>): Promise<T> {
    const resumeParent = taskSlotStorage.getStore()?.suspend();
    let slot: TaskSlot | undefined;
    try {
      const waiting = this.acquire(signal);
      if (waiting !== undefined) await waiting;
      slot = new TaskSlot(this, signal);
      signal.throwIfAborted();
      return await taskSlotStorage.run(slot, work);
    } finally {
      slot?.close();
      if (resumeParent !== undefined) await resumeParent();
    }
  }

  currentOwner(): symbol | undefined {
    return taskSlotStorage.getStore()?.id;
  }

  wait<T>(promise: Promise<T>, owner: symbol | undefined): Promise<T> {
    // The owner must keep its slot while producing the shared result.
    if (owner === this.currentOwner()) return promise;
    const resumeParent = taskSlotStorage.getStore()?.suspend();
    return resumeParent === undefined ? promise : promise.finally(resumeParent);
  }

  acquire(signal: AbortSignal): Promise<void> | undefined {
    signal.throwIfAborted();
    if (this.#available > 0) {
      this.#available -= 1;
      return;
    }
    return new Promise<void>((resolve, reject) => {
      const waiter: TaskWaiter = {
        signal,
        resolve,
        onAbort: () => {
          const index = this.#waiters.indexOf(waiter);
          if (index !== -1) this.#waiters.splice(index, 1);
          reject(signal.reason);
        },
      };
      this.#waiters.push(waiter);
      signal.addEventListener('abort', waiter.onAbort, { once: true });
      if (signal.aborted) waiter.onAbort();
    });
  }

  release(): void {
    const waiter = this.#waiters.shift();
    if (waiter === undefined) {
      this.#available += 1;
      return;
    }
    waiter.signal.removeEventListener('abort', waiter.onAbort);
    waiter.resolve();
  }
}

interface SlotResumption {
  readonly promise: Promise<void>;
  readonly resolve: () => void;
  readonly reject: (error: unknown) => void;
}

class TaskSlot {
  readonly id = Symbol('task-slot');
  readonly #scheduler: TaskScheduler;
  readonly #signal: AbortSignal;
  #held = true;
  #closed = false;
  #children = 0;
  #resuming = false;
  #resumption: SlotResumption | undefined;

  constructor(scheduler: TaskScheduler, signal: AbortSignal) {
    this.#scheduler = scheduler;
    this.#signal = signal;
  }

  suspend(): (() => Promise<void>) | undefined {
    if (this.#closed) return undefined;
    if (this.#resumption === undefined) {
      let resolve!: () => void;
      let reject!: (error: unknown) => void;
      const promise = new Promise<void>((resolvePromise, rejectPromise) => {
        resolve = resolvePromise;
        reject = rejectPromise;
      });
      this.#resumption = { promise, resolve, reject };
    }
    const resumption = this.#resumption;
    this.#children += 1;
    // Nested work can use this slot until all children have returned.
    if (this.#held) {
      this.#held = false;
      this.#scheduler.release();
    }
    let returned = false;
    return async () => {
      if (!returned) {
        returned = true;
        this.#children -= 1;
        if (this.#children === 0 && !this.#closed && !this.#resuming) {
          this.#resuming = true;
          void this.#resume(resumption);
        }
      }
      await resumption.promise;
    };
  }

  async #resume(resumption: SlotResumption): Promise<void> {
    try {
      const waiting = this.#scheduler.acquire(this.#signal);
      if (waiting !== undefined) await waiting;
      this.#resuming = false;
      if (this.#closed || this.#children !== 0) {
        this.#scheduler.release();
        if (this.#closed) resumption.resolve();
        return;
      }
      this.#held = true;
      this.#resumption = undefined;
      resumption.resolve();
    } catch (error) {
      this.#resuming = false;
      resumption.reject(error);
    }
  }

  close(): void {
    this.#closed = true;
    if (this.#held) {
      this.#held = false;
      this.#scheduler.release();
    }
    this.#resumption?.resolve();
  }
}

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
  readonly #scheduler: TaskScheduler;
  readonly #shared = new Map<unknown, {
    readonly promise: Promise<unknown>;
    readonly owner: symbol | undefined;
  }>();
  readonly #cleanup = new Map<unknown, () => MaybePromise<void>>();
  #cleanupPromise: Promise<void> | undefined;

  constructor(
    sparkContext: SparkContext,
    jobId: number,
    signal: AbortSignal,
    options: {
      readonly parallelism: number;
      readonly maxFailures: number;
      readonly stageForRDD?: (rddId: number) => number | undefined;
      readonly onTaskFailure: (error: unknown) => void;
      readonly scheduler?: TaskScheduler;
    },
  ) {
    this.sparkContext = sparkContext;
    this.jobId = jobId;
    this.signal = signal;
    this.#parallelism = options.parallelism;
    this.#maxFailures = options.maxFailures;
    this.#stageForRDD = options.stageForRDD ?? (() => undefined);
    this.#onTaskFailure = options.onTaskFailure;
    this.#scheduler = options.scheduler ?? new TaskScheduler(options.parallelism);
  }

  runTask<T>(options: TaskExecutionOptions<T>): Promise<T> {
    return this.#scheduler.run(options.signal, () => executeTaskWithRetries(options));
  }

  currentTaskOwner(): symbol | undefined {
    return this.#scheduler.currentOwner();
  }

  waitFor<T>(promise: Promise<T>, owner: symbol | undefined): Promise<T> {
    return this.#scheduler.wait(promise, owner);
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
          results[resultIndex] = await this.runTask({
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
    if (this.#cleanupPromise !== undefined) return;
    if (!this.#cleanup.has(key)) this.#cleanup.set(key, cleanup);
  }

  cleanup(): Promise<void> {
    if (this.#cleanupPromise !== undefined) return this.#cleanupPromise;
    const callbacks = [...this.#cleanup.values()];
    this.#cleanup.clear();
    this.#cleanupPromise = Promise.allSettled(
      callbacks.map((callback) => Promise.resolve().then(callback)),
    ).then(() => undefined);
    return this.#cleanupPromise;
  }

  getOrCreate<T>(key: unknown, create: () => Promise<T>): Promise<T> {
    const existing = this.#shared.get(key);
    if (existing !== undefined) {
      return this.waitFor(existing.promise as Promise<T>, existing.owner);
    }

    const pending = Promise.resolve().then(create);
    const entry = { promise: pending, owner: this.currentTaskOwner() };
    this.#shared.set(key, entry);
    void pending.catch(() => {
      if (this.#shared.get(key) === entry) this.#shared.delete(key);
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

export async function executeTaskWithRetries<T>(options: TaskExecutionOptions<T>): Promise<T> {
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

/** @internal */
export function waitWithSignal<T>(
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
