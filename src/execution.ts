import { AsyncLocalStorage } from 'node:async_hooks';
import { invalidArgument, SparkError } from './errors.js';
import { INTERNAL_FACTORY_TOKEN, isInternalFactoryToken } from './internal.js';
import type { SparkContext } from './context.js';
import type { RDD } from './rdd.js';
import {
  closeWithoutWaiting,
  deferredRows,
  drainRows,
  filterRows,
  isPromiseLike,
  mapRows,
  rowsOf,
  RowStream,
  taskCheckpoint,
  type MaybePromise,
  type RowIterator,
  type RowStep,
  type SyncOrAsyncIterable,
} from './rows.js';

/** @internal */
export { isPromiseLike } from './rows.js';
export { taskCheckpoint } from './rows.js';
export type { MaybePromise, SyncOrAsyncIterable } from './rows.js';

const taskContextStorage = new AsyncLocalStorage<TaskContext>();
const taskSlotStorage = new AsyncLocalStorage<TaskSlot | undefined>();
const taskAttemptObserverStorage = new AsyncLocalStorage<TaskAttemptObserver>();

/** @internal */
export interface TaskAttemptObserver {
  started(taskContext: TaskContext): void;
  completed(taskContext: TaskContext): void;
  failed(taskContext: TaskContext, willRetry: boolean): void;
}

/** @internal */
export function withTaskAttemptObserver<T>(
  observer: TaskAttemptObserver,
  operation: () => T,
): T {
  return taskAttemptObserverStorage.run(observer, operation);
}

interface TaskExecutionOptions<T> {
  readonly jobId: number;
  readonly stageId: number;
  readonly partitionId: number;
  readonly maxFailures: number;
  readonly signal: AbortSignal;
  readonly timeoutMs?: number;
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
  readonly #pendingWork = new Set<Promise<unknown>>();
  readonly #idleWaiters: (() => void)[] = [];
  readonly #parallelism: number;
  #available: number;

  constructor(parallelism: number) {
    if (!Number.isSafeInteger(parallelism) || parallelism < 1) {
      throw invalidArgument('Task parallelism must be a positive safe integer');
    }
    this.#parallelism = parallelism;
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

  track(work: Promise<unknown>): void {
    if (this.#pendingWork.has(work)) return;
    this.#pendingWork.add(work);
    const finish = (): void => {
      this.#pendingWork.delete(work);
      this.#notifyIdle();
    };
    void work.then(finish, finish);
  }

  whenIdle(): Promise<void> {
    if (this.#available === this.#parallelism && this.#pendingWork.size === 0) {
      return Promise.resolve();
    }
    return new Promise<void>((resolve) => this.#idleWaiters.push(resolve));
  }

  #notifyIdle(): void {
    if (this.#available !== this.#parallelism || this.#pendingWork.size !== 0) return;
    for (const resolve of this.#idleWaiters.splice(0)) resolve();
  }

  /** Tells whether the caller runs inside a task of this scheduler. */
  isRunningTask(): boolean {
    return taskSlotStorage.getStore()?.belongsTo(this) === true;
  }

  /**
   * Starts work that several tasks may wait for, outside the current slot. If
   * the work depended on that slot, two tasks that start one piece of work each
   * and wait for the other's would block each other forever.
   */
  detach<T>(work: () => T): T {
    return taskSlotStorage.run(undefined, work);
  }

  /** Waits for shared work and lets other tasks use the slot meanwhile. */
  wait<T>(promise: Promise<T>): Promise<T> {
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
      this.#notifyIdle();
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
  readonly #scheduler: TaskScheduler;
  readonly #signal: AbortSignal;
  #held = true;
  #closed = false;
  #children = 0;
  #resuming = false;
  #pending = 0;
  #resumption: SlotResumption | undefined;

  constructor(scheduler: TaskScheduler, signal: AbortSignal) {
    this.#scheduler = scheduler;
    this.#signal = signal;
  }

  belongsTo(scheduler: TaskScheduler): boolean {
    return this.#scheduler === scheduler;
  }

  track(work: Promise<unknown>): void {
    this.#pending += 1;
    this.#scheduler.track(work);
    const finish = (): void => {
      this.#pending -= 1;
      this.#releaseClosedSlot();
    };
    void work.then(finish, finish);
  }

  #releaseClosedSlot(): void {
    if (!this.#closed || !this.#held || this.#pending !== 0) return;
    this.#held = false;
    this.#scheduler.release();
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
    this.#releaseClosedSlot();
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
  readonly count?: bigint;
}

/** @internal */
export interface TaskAccumulator {
  _combineTaskUpdate(existing: unknown, value: unknown, count: bigint): unknown;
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
  readonly #remoteAccumulatorUpdates = new Map<number, RemoteAccumulatorUpdate>();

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

  /** @internal Allows serialized partition actions to use the worker's row iterator. */
  _drainRows<T>(values: AsyncIterable<T>, visit: (value: T) => void): Promise<void> {
    return drainRows(values, this.signal, visit);
  }

  /** @internal Let serialized tasks pause at selected rows without awaiting every input. */
  _filterRows<T>(values: AsyncIterable<T>, select: (value: T) => boolean): AsyncIterable<T> {
    return new RowStream(filterRows(rowsOf(values), select, this.signal));
  }

  /** @internal Map a task's input through the first terminal row, then close the source. */
  _mapRowsUntil<T, U>(
    values: AsyncIterable<T>, project: (value: T) => U, last: (value: U) => boolean,
  ): AsyncIterable<U> {
    let finished = false;
    const mapped = mapRows(rowsOf(values), value => {
      const result = project(value);
      finished = last(result);
      return result;
    });
    return new RowStream({
      next: () => finished ? new RowStream(mapped).return() : mapped.next(),
      return: () => mapped.return?.(),
    });
  }

  isInterrupted(): boolean {
    return this.signal.aborted;
  }

  /** @internal */
  _recordAccumulatorUpdate(accumulator: TaskAccumulator, value: unknown, count = 1n): void {
    const existing = this.#accumulatorUpdates.get(accumulator);
    this.#accumulatorUpdates.set(
      accumulator,
      accumulator._combineTaskUpdate(existing, value, count),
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
    const previous = this.#remoteAccumulatorUpdates.get(id);
    const sum = kind === 'long'
      ? BigInt.asIntN(64, (previous?.value as bigint | undefined ?? 0n) + (value as bigint))
      : (previous?.value as number | undefined ?? 0) + (value as number);
    const count = BigInt.asIntN(64, previous === undefined ? 1n : (previous.count ?? 1n) + 1n);
    this.#remoteAccumulatorUpdates.set(id, {
      id, kind, value: sum, ...(count === 1n ? {} : { count }),
    });
  }

  /** @internal */
  _getRemoteAccumulatorUpdates(): readonly RemoteAccumulatorUpdate[] {
    return [...this.#remoteAccumulatorUpdates.values()];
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
  /** A bounded action may close a partition before its last row. */
  readonly hasRecordLimit: boolean;
  readonly #parallelism: number;
  readonly #maxFailures: number;
  readonly #taskTimeoutMs: number;
  readonly #stageForRDD: (rddId: number) => number | undefined;
  readonly #onTaskFailure: (error: unknown) => void;
  readonly #scheduler: TaskScheduler;
  readonly #shared = new Map<unknown, Promise<unknown>>();
  readonly #cleanup = new Map<unknown, () => MaybePromise<void>>();
  #cleanupPromise: Promise<void> | undefined;

  constructor(
    sparkContext: SparkContext,
    jobId: number,
    signal: AbortSignal,
    options: {
      readonly parallelism: number;
      readonly maxFailures: number;
      readonly hasRecordLimit?: boolean;
      readonly stageForRDD?: (rddId: number) => number | undefined;
      readonly onTaskFailure: (error: unknown) => void;
      readonly scheduler?: TaskScheduler;
      readonly taskTimeoutMs?: number;
    },
  ) {
    this.sparkContext = sparkContext;
    this.jobId = jobId;
    this.signal = signal;
    this.hasRecordLimit = options.hasRecordLimit ?? false;
    this.#parallelism = options.parallelism;
    this.#maxFailures = options.maxFailures;
    this.#taskTimeoutMs = options.taskTimeoutMs ?? 0;
    this.#stageForRDD = options.stageForRDD ?? (() => undefined);
    this.#onTaskFailure = options.onTaskFailure;
    this.#scheduler = options.scheduler ?? new TaskScheduler(options.parallelism);
  }

  runTask<T>(options: TaskExecutionOptions<T>): Promise<T> {
    return this.#scheduler.run(options.signal, () => executeTaskWithRetries({
      ...options, timeoutMs: this.#taskTimeoutMs,
    }));
  }

  /** Waits for shared work without holding the slot of the current task. */
  waitFor<T>(promise: Promise<T>): Promise<T> {
    return this.#scheduler.wait(promise);
  }

  /** Starts shared work outside the slot of the current task. */
  detach<T>(work: () => T): T {
    return this.#scheduler.detach(work);
  }

  /** Runs shared work like `detach()`, but in a task slot of its own. */
  runInOwnSlot<T>(work: () => Promise<T>): Promise<T> {
    return this.detach(() => this.#scheduler.run(this.signal, work));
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
    let shared = this.#shared.get(key) as Promise<T> | undefined;
    if (shared === undefined) {
      const created = this.detach(() => Promise.resolve().then(create));
      this.#shared.set(key, created);
      void created.catch(() => {
        if (this.#shared.get(key) === created) this.#shared.delete(key);
      });
      shared = created;
    }
    return this.waitFor(shared);
  }
}

export function iterate<T>(values: SyncOrAsyncIterable<T>): RowStream<T> {
  return new RowStream(deferredRows(() => rowsOf(values)));
}

export async function collectAsync<T>(
  values: AsyncIterable<T>,
  signal?: AbortSignal,
): Promise<T[]> {
  const result: T[] = [];
  // A running task is cancelled by its scheduler. Other callers stop waiting here.
  const inTask = taskContextStorage.getStore() !== undefined;
  const rows = rowsOf(values);
  try {
    signal?.throwIfAborted();
    for (;;) {
      if (signal !== undefined) {
        const checkpoint = taskCheckpoint(signal, result.length);
        if (checkpoint !== undefined) await checkpoint;
      }
      const pending = rows.next();
      let step: RowStep<T>;
      if (isPromiseLike(pending)) {
        step = inTask || signal === undefined
          ? await pending
          : await waitWithSignal(pending, signal);
        signal?.throwIfAborted();
      } else {
        step = pending;
      }
      if (step.done) return result;
      result.push(step.value);
    }
  } catch (error) {
    await closeRows(rows, signal);
    throw error;
  }
}

/** Closes rows after a failure. A cancelled task does not wait for cleanup. */
async function closeRows(rows: RowIterator<unknown>, signal: AbortSignal | undefined): Promise<void> {
  if (signal?.aborted) {
    closeWithoutWaiting(rows);
    return;
  }
  try {
    await rows.return?.();
  } catch {
    // The original failure is reported instead.
  }
}

export function nextWithSignal<T>(
  iterator: AsyncIterator<T>,
  signal?: AbortSignal,
): Promise<IteratorResult<T>> {
  if (signal === undefined) return Promise.resolve().then(() => iterator.next());
  signal.throwIfAborted();
  return waitWithSignal(Promise.resolve().then(() => iterator.next()), signal);
}

export async function executeTaskWithRetries<T>(options: TaskExecutionOptions<T>): Promise<T> {
  const observer = taskAttemptObserverStorage.getStore();
  for (let attemptNumber = 0;
    attemptNumber < options.maxFailures;
    attemptNumber += 1) {
    options.signal.throwIfAborted();
    const deadline = options.timeoutMs ? new AbortController() : undefined;
    const timer = deadline === undefined ? undefined : setTimeout(() => {
      deadline.abort(new SparkError(
        'TASK_FAILED', `Task ${options.partitionId} exceeded the ${options.timeoutMs}ms deadline`,
      ));
    }, options.timeoutMs);
    const signal = deadline === undefined
      ? options.signal : AbortSignal.any([options.signal, deadline.signal]);
    const taskContext = TaskContext._create(INTERNAL_FACTORY_TOKEN, {
      jobId: options.jobId,
      stageId: options.stageId,
      partitionId: options.partitionId,
      attemptNumber,
      signal,
    });
    observer?.started(taskContext);
    try {
      const result = await waitWithSignal(
        TaskContext.run(taskContext, () => options.run(taskContext)),
        signal,
      );
      signal.throwIfAborted();
      taskContext._commitAccumulatorUpdates();
      observer?.completed(taskContext);
      return result;
    } catch (error) {
      const timedOut = deadline?.signal.aborted && !options.signal.aborted;
      const willRetry = !timedOut &&
        !(error instanceof SparkError && error.code === 'INVALID_ARGUMENT') &&
        !options.signal.aborted && attemptNumber + 1 < options.maxFailures;
      observer?.failed(taskContext, willRetry);
      if (timedOut) throw deadline.signal.reason;
      if (error instanceof SparkError && error.code === 'INVALID_ARGUMENT') {
        throw error;
      }
      if (!willRetry) {
        throw error;
      }
    } finally {
      if (timer !== undefined) clearTimeout(timer);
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
  const slot = taskSlotStorage.getStore();
  return new Promise<T>((resolve, reject) => {
    const cleanup = (): void => signal.removeEventListener('abort', onAbort);
    const onAbort = (): void => {
      cleanup();
      slot?.track(pending);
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

export async function collectUpTo<T>(
  values: AsyncIterable<T>,
  limit: number,
  signal: AbortSignal,
): Promise<T[]> {
  const source = rowsOf(values);
  const rows: T[] = [];
  let closed = false;
  let pulling = false;
  const closeOnAbort = (): void => {
    // A callback that cancels its own task cannot be closed while it runs.
    if (closed || pulling) return;
    closed = true;
    closeWithoutWaiting(source);
  };
  signal.addEventListener('abort', closeOnAbort, { once: true });
  try {
    while (rows.length < limit) {
      const checkpoint = taskCheckpoint(signal, rows.length);
      if (checkpoint !== undefined) await checkpoint;
      pulling = true;
      const pending = source.next();
      pulling = false;
      let step: RowStep<T>;
      if (isPromiseLike(pending)) {
        if (signal.aborted) closeOnAbort();
        step = await pending;
        signal.throwIfAborted();
      } else {
        step = pending;
      }
      if (step.done) {
        closed = true;
        break;
      }
      rows.push(step.value);
    }
    if (!closed) {
      closed = true;
      await source.return?.();
    }
    return rows;
  } catch (error) {
    if (!closed) {
      closed = true;
      await closeRows(source, signal);
    }
    throw error;
  } finally {
    signal.removeEventListener('abort', closeOnAbort);
  }
}

/** Checks for cancellation while a callback consumes a partition. */
export function throwOnAbort<T>(
  values: AsyncIterable<T>,
  signal: AbortSignal,
): RowStream<T> {
  const rows = rowsOf(values);
  let requests = 0;
  const pull = (): MaybePromise<RowStep<T>> => rows.next();
  return new RowStream<T>({
    next() {
      signal.throwIfAborted();
      const checkpoint = taskCheckpoint(signal, requests++);
      return checkpoint === undefined ? rows.next() : checkpoint.then(pull);
    },
    return() {
      if (!signal.aborted) return rows.return?.();
      closeWithoutWaiting(rows);
      return undefined;
    },
  });
}

/**
 * Yields the rows returned by a partition callback, which is called when the
 * first one is requested. The callback receives a stream for each source.
 */
export function callbackRows<Inputs extends readonly AsyncIterable<any>[], U>(
  sources: readonly RowIterator<unknown>[],
  callback: (...inputs: Inputs) => MaybePromise<SyncOrAsyncIterable<U>>,
  signal: AbortSignal,
): RowIterator<U> {
  // A cancelled callback must see an error, not what looks like complete input.
  const inputs = sources.map((source) => throwOnAbort(new RowStream(source), signal));
  const release = (): Promise<unknown> => Promise.all(inputs.map((input) => input.release()));
  let running: Promise<void> | undefined;
  const output = deferredRows<U>(() => {
    const returned = callback(...inputs as readonly AsyncIterable<unknown>[] as Inputs);
    if (!isPromiseLike(returned)) return rowsOf(returned);
    const rows = Promise.resolve(returned).then((values) => rowsOf(values));
    const finish = (): void => { running = undefined; };
    running = rows.then(finish, finish);
    return rows;
  });
  const observe = (step: RowStep<U>): MaybePromise<RowStep<U>> =>
    step.done ? release().then(() => step) : step;
  return {
    next() {
      const step = output.next();
      return isPromiseLike(step) ? step.then(observe) : observe(step);
    },
    async return() {
      const stillRunning = running;
      try {
        await output.return?.();
      } finally {
        // A pending callback keeps its input until it has finished.
        if (stillRunning === undefined) await release();
        else void stillRunning.then(release);
      }
    },
  };
}
