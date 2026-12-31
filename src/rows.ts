import { setImmediate as nextEventLoopTurn } from 'node:timers/promises';
import { invalidArgument } from './errors.js';

export type MaybePromise<T> = T | Promise<T>;

/** Feed a partition to a synchronous accumulator, awaiting asynchronous input as needed. */
export type PartitionVisitor<T> = (add: (value: T) => void) => Promise<void>;

export type SyncOrAsyncIterable<T> =
  | Iterable<T>
  | AsyncIterable<T>;

/** @internal */
export function isPromiseLike<T>(value: MaybePromise<T>): value is Promise<T> {
  return value !== null && (typeof value === 'object' || typeof value === 'function') &&
    typeof (value as Promise<T>).then === 'function';
}

/** How long tasks may run before the event loop gets a turn. */
const turnBudgetMs = 10;
let turnStartedAt = performance.now();
let pendingTurn: Promise<void> | undefined;

/**
 * Checks cancellation every few rows and gives timers and I/O a turn once the
 * running tasks have used their time budget. All tasks share the same budget.
 */
export function taskCheckpoint(signal: AbortSignal, row: number): Promise<void> | undefined {
  if ((row & 15) !== 0) return undefined;
  signal.throwIfAborted();
  if (performance.now() - turnStartedAt < turnBudgetMs) return undefined;
  pendingTurn ??= nextEventLoopTurn().then(() => {
    pendingTurn = undefined;
    turnStartedAt = performance.now();
  });
  return pendingTurn.then(() => signal.throwIfAborted());
}

export type RowStep<T> = IteratorResult<T, void>;

/**
 * A pull iterator that hands over a row directly when it is available and
 * returns a promise only when a step has to wait. Pipelines of synchronous
 * callbacks therefore run without a promise per row, while rows are still
 * produced one at a time and on demand.
 *
 * A consumer calls `return()` whenever it stops before seeing `done`,
 * including after an error.
 */
export interface RowIterator<T> {
  next(): MaybePromise<RowStep<T>>;
  return?(): unknown;
}

const finishedStep: RowStep<never> = Object.freeze({ done: true, value: undefined });

/** Exposes rows to callbacks as an async iterable. */
export class RowStream<T> implements AsyncIterableIterator<T, void, undefined> {
  readonly #rows: RowIterator<T>;
  #pending: Promise<void> | undefined;
  #finished = false;

  constructor(rows: RowIterator<T>) {
    this.#rows = rows;
  }

  [Symbol.asyncIterator](): this {
    return this;
  }

  next(): Promise<RowStep<T>> {
    if (this.#pending !== undefined) {
      return this.#hold(this.#pending.then(() => this.#advance()));
    }
    try {
      const step = this.#advance();
      return isPromiseLike(step) ? this.#hold(step) : Promise.resolve(step);
    } catch (error) {
      return Promise.reject(error);
    }
  }

  return(): Promise<RowStep<T>> {
    if (this.#pending !== undefined) {
      return this.#hold(this.#pending.then(() => this.#close()));
    }
    try {
      return this.#hold(Promise.resolve(this.#close()));
    } catch (error) {
      return Promise.reject(error);
    }
  }

  /** Closes the source, but does not wait for a request that may never settle. */
  async release(): Promise<void> {
    if (this.#finished) return;
    const waiting = this.#pending !== undefined;
    const closing = this.return().then(() => undefined, () => undefined);
    if (!waiting) await closing;
  }

  /** Hands the remaining rows to another pipeline stage. */
  detach(): RowIterator<T> {
    if (this.#pending !== undefined) return new AsyncRows(this);
    if (this.#finished) return emptyRows();
    this.#finished = true;
    return this.#rows;
  }

  // Requests are answered in order, as they are by an async generator.
  #hold(step: Promise<RowStep<T>>): Promise<RowStep<T>> {
    const release = (): void => {
      if (this.#pending === settled) this.#pending = undefined;
    };
    const settled: Promise<void> = step.then(release, release);
    this.#pending = settled;
    return step;
  }

  #advance(): MaybePromise<RowStep<T>> {
    if (this.#finished) return finishedStep;
    try {
      const step = this.#rows.next();
      if (isPromiseLike(step)) {
        return step.then((settled) => this.#observe(settled), (error) => this.#fail(error));
      }
      return this.#observe(step);
    } catch (error) {
      return this.#fail(error);
    }
  }

  // Methods, unlike function fields, keep the stream covariant in its row type.
  #observe(step: RowStep<T>): RowStep<T> {
    if (step.done) this.#finished = true;
    return step;
  }

  async #fail(error: unknown): Promise<never> {
    this.#finished = true;
    await closeAfterFailure(this.#rows);
    throw error;
  }

  #close(): MaybePromise<RowStep<T>> {
    if (this.#finished) return finishedStep;
    this.#finished = true;
    const closing = this.#rows.return?.();
    return isPromiseLike(closing)
      ? Promise.resolve(closing).then(() => finishedStep) : finishedStep;
  }
}

/** Adapts an async iterator that belongs to user code or a stream. */
class AsyncRows<T> implements RowIterator<T> {
  readonly #iterator: AsyncIterator<T, void>;
  /** Async generators never yield promises. Other iterators might. */
  readonly #resolved: boolean;

  constructor(values: AsyncIterable<T>) {
    this.#iterator = values[Symbol.asyncIterator]() as AsyncIterator<T, void>;
    this.#resolved = this.#iterator instanceof RowStream ||
      Object.prototype.toString.call(this.#iterator) === '[object AsyncGenerator]';
  }

  next(): MaybePromise<RowStep<T>> {
    const step = this.#iterator.next();
    return this.#resolved ? step : Promise.resolve(step).then((settled) =>
      settled.done ? finishedStep : rowStep(settled.value));
  }

  return(): unknown {
    return this.#iterator.return?.();
  }
}

class SyncRows<T> implements RowIterator<T> {
  readonly #iterator: Iterator<T>;

  constructor(values: Iterable<T>) {
    this.#iterator = values[Symbol.iterator]();
  }

  next(): MaybePromise<RowStep<T>> {
    const step = this.#iterator.next();
    return step.done ? finishedStep : rowStep(step.value);
  }

  return(): unknown {
    return this.#iterator.return?.();
  }
}

/** Creates a step for a value, waiting for it first when it is a promise. */
function rowStep<T>(value: MaybePromise<T>): MaybePromise<RowStep<T>> {
  return isPromiseLike(value)
    ? Promise.resolve(value).then((resolved) => ({ done: false, value: resolved }))
    : { done: false, value };
}

export function emptyRows<T>(): RowIterator<T> {
  return { next: () => finishedStep };
}

/** Takes over an iterable so its rows can be pulled without a promise each. */
export function rowsOf<T>(values: SyncOrAsyncIterable<T>): RowIterator<T> {
  if (values instanceof RowStream) return (values as RowStream<T>).detach();
  if (Array.isArray(values) && values[Symbol.iterator] === Array.prototype[Symbol.iterator]) {
    return arrayRows(values as readonly T[]);
  }
  const target = Object(values) as Partial<AsyncIterable<T> & Iterable<T>>;
  if (typeof target[Symbol.asyncIterator] === 'function') {
    return new AsyncRows(values as AsyncIterable<T>);
  }
  if (typeof target[Symbol.iterator] === 'function') return new SyncRows(values as Iterable<T>);
  throw new TypeError(`Expected an iterable of rows, received ${describe(values)}`);
}

function describe(value: unknown): string {
  if (value === null) return 'null';
  return typeof value === 'object' ? Object.prototype.toString.call(value) : typeof value;
}

/** Yields array elements, checking for cancellation when a signal is given. */
export function arrayRows<T>(
  values: readonly MaybePromise<T>[],
  signal?: AbortSignal,
): RowIterator<T> {
  let index = 0;
  const take = (): MaybePromise<RowStep<T>> =>
    index < values.length ? rowStep(values[index++] as MaybePromise<T>) : finishedStep;
  if (signal === undefined) return { next: take };
  return {
    next() {
      const checkpoint = taskCheckpoint(signal, index);
      return checkpoint === undefined ? take() : checkpoint.then(take);
    },
  };
}

/** Yields a value for each index, creating it when the row is requested. */
export function generatedRows<T>(
  count: number,
  signal: AbortSignal,
  create: (index: number) => T,
): RowIterator<T> {
  let index = 0;
  const take = (): RowStep<T> =>
    index < count ? { done: false, value: create(index++) } : finishedStep;
  return {
    next() {
      const checkpoint = taskCheckpoint(signal, index);
      return checkpoint === undefined ? take() : checkpoint.then(take);
    },
  };
}

/** Yields one partition of a range. Number ranges hold safe integers only. */
export function rangeRows(
  first: bigint,
  step: bigint,
  length: bigint,
  outputBigInt: boolean,
  signal: AbortSignal,
): RowIterator<number | bigint> {
  // A numeric loop index stops advancing at 2^53. Keep wide partitions exact.
  if (length > BigInt(Number.MAX_SAFE_INTEGER)) {
    let remaining = length;
    let value = first;
    let tick = 0;
    const take = (): RowStep<number | bigint> => {
      if (remaining === 0n) return finishedStep;
      const current = value;
      value += step;
      remaining--;
      return { done: false, value: outputBigInt ? current : Number(current) };
    };
    return {
      next() {
        const checkpoint = taskCheckpoint(signal, tick);
        tick = (tick + 1) & 15;
        return checkpoint === undefined ? take() : checkpoint.then(take);
      },
    };
  }
  const count = Number(length);
  if (outputBigInt) {
    let value = first - step;
    return generatedRows<number | bigint>(count, signal, () => {
      value += step;
      return value;
    });
  }
  const increment = Number(step);
  let value = Number(first);
  return generatedRows<number | bigint>(count, signal, () => {
    const current = value;
    value += increment;
    return current;
  });
}

/** Yields the same value a number of times. */
export function* repeatedRows<T>(value: T, count: number): Generator<T, void, unknown> {
  for (let copy = 0; copy < count; copy += 1) yield value;
}

/** Delays opening a source until its first row is requested. */
export function deferredRows<T>(open: () => MaybePromise<RowIterator<T>>): RowIterator<T> {
  let rows: RowIterator<T> | undefined;
  let closed = false;
  const start = (opened: RowIterator<T>): MaybePromise<RowStep<T>> => {
    if (closed) {
      // The consumer was cancelled while the source was opening.
      closeWithoutWaiting(opened);
      return finishedStep;
    }
    rows = opened;
    return opened.next();
  };
  return {
    next() {
      if (rows !== undefined) return rows.next();
      const opened = open();
      return isPromiseLike(opened) ? opened.then(start) : start(opened);
    },
    return() {
      closed = true;
      return rows?.return?.();
    },
  };
}

/** Runs each step on a fresh stack to bound recursion in very long lineages. */
export function detachedRows<T>(open: () => RowIterator<T>): RowIterator<T> {
  let rows: RowIterator<T> | undefined;
  const pull = (): MaybePromise<RowStep<T>> => (rows ??= open()).next();
  return {
    next: () => Promise.resolve().then(pull),
    return: () => rows === undefined
      ? undefined
      : Promise.resolve().then(() => rows?.return?.()),
  };
}

/** Yields the rows of several sources in order, opening each when it is reached. */
export function concatenatedRows<T>(
  count: number,
  open: (index: number) => RowIterator<T>,
): RowIterator<T> {
  let index = 0;
  let current: RowIterator<T> | undefined;
  const advance = async (pending: Promise<RowStep<T>>): Promise<RowStep<T>> => {
    const step = await pending;
    if (!step.done) return step;
    current = undefined;
    return next();
  };
  const next = (): MaybePromise<RowStep<T>> => {
    for (;;) {
      if (current === undefined) {
        if (index >= count) return finishedStep;
        current = open(index++);
      }
      const step = current.next();
      if (isPromiseLike(step)) return advance(step);
      if (!step.done) return step;
      current = undefined;
    }
  };
  return { next, return: () => current?.return?.() };
}

/** Stream the first group of pairs while saving the right rows for subsequent groups. */
export function cartesianRows<T, U>(
  left: RowIterator<T>,
  right: RowIterator<U>,
  signal: AbortSignal,
  onComplete?: (rows: readonly U[]) => void,
): RowIterator<readonly [T, U]> {
  let first = true;
  const saved: U[] = [];
  const stop = async (): Promise<RowStep<T>> => {
    await left.return?.();
    return finishedStep;
  };
  const outer: RowIterator<T> = {
    next() {
      if (first) { return left.next(); }
      // Only reaching the next group proves the right input was exhausted.
      // A partial read, failure or cancellation must never publish a prefix.
      if (onComplete) {
        onComplete(saved);
        onComplete = undefined;
      }
      return saved.length > 0 ? left.next() : stop();
    },
    return: () => left.return?.(),
  };
  return flatMapRows(outer, value => {
    if (first) {
      first = false;
      return new RowStream(mapRows(right, item => {
        saved.push(item);
        return [value, item] as const;
      }));
    }
    return new RowStream(generatedRows(saved.length, signal,
      index => [value, saved[index]!] as const));
  }, signal);
}

/** Pull left before right so both inputs can share one task slot. */
export function zipRows<T, U>(
  left: RowIterator<T>,
  right: RowIterator<U>,
  signal: AbortSignal,
  partitionId: number,
): RowIterator<readonly [T, U]> {
  type Pair = RowStep<readonly [T, U]>;
  const pair = (a: RowStep<T>, b: RowStep<U>): Pair => {
    signal.throwIfAborted();
    if (a.done || b.done) {
      if (a.done !== b.done) {
        throw invalidArgument(`zip() partition ${partitionId} has unequal row counts`);
      }
      return finishedStep;
    }
    return { done: false, value: [a.value, b.value] };
  };
  const readRight = (a: RowStep<T>): MaybePromise<Pair> => {
    signal.throwIfAborted();
    const b = right.next();
    return isPromiseLike(b) ? b.then((step) => pair(a, step)) : pair(a, b);
  };
  return {
    next() {
      signal.throwIfAborted();
      const a = left.next();
      return isPromiseLike(a) ? a.then(readRight) : readRight(a);
    },
    async return() {
      // A failure closing either input must not mask the task error or skip the other.
      await Promise.all([closeAfterFailure(left), closeAfterFailure(right)]);
    },
  };
}

export function mapRows<T, U>(
  parent: RowIterator<T>,
  mapper: (value: T) => MaybePromise<U>,
): RowIterator<U> {
  const apply = (step: RowStep<T>): MaybePromise<RowStep<U>> =>
    step.done ? finishedStep : rowStep(mapper(step.value));
  return {
    next() {
      const step = parent.next();
      return isPromiseLike(step) ? step.then(apply) : apply(step);
    },
    return: () => parent.return?.(),
  };
}

export function filterRows<T>(
  parent: RowIterator<T>,
  predicate: (value: T) => MaybePromise<boolean>,
  signal: AbortSignal,
): RowIterator<T> {
  // The consumer does not see rejected rows, so they need checkpoints here.
  let rejected = 0;
  let closed = false;
  const search = async (
    pending: MaybePromise<RowStep<T>>,
    decision?: Promise<boolean>,
  ): Promise<RowStep<T>> => {
    let step = await pending;
    let selected: MaybePromise<boolean> | undefined = decision;
    for (;;) {
      if (step.done || closed) return finishedStep;
      selected ??= predicate(step.value);
      if (isPromiseLike(selected) ? await selected : selected) return step;
      selected = undefined;
      const checkpoint = taskCheckpoint(signal, rejected++);
      if (checkpoint !== undefined) {
        await checkpoint;
        if (closed) return finishedStep;
      }
      const following = parent.next();
      step = isPromiseLike(following) ? await following : following;
    }
  };
  return {
    next() {
      for (;;) {
        const step = parent.next();
        if (isPromiseLike(step)) return search(step);
        if (step.done) return step;
        const selected = predicate(step.value);
        if (isPromiseLike(selected)) return search(step, selected);
        if (selected) return step;
        const checkpoint = taskCheckpoint(signal, rejected++);
        if (checkpoint !== undefined) {
          return search(checkpoint.then(() => closed ? finishedStep : parent.next()));
        }
      }
    },
    return() {
      closed = true;
      return parent.return?.();
    },
  };
}

export function flatMapRows<T, U>(
  parent: RowIterator<T>,
  mapper: (value: T) => MaybePromise<SyncOrAsyncIterable<U>>,
  signal: AbortSignal,
): RowIterator<U> {
  let inner: RowIterator<U> | undefined;
  let requests = 0;
  // The consumer does not see rows without output, so they need checkpoints here.
  let inputs = 0;
  let closed = false;
  let array: readonly MaybePromise<U>[] | undefined;
  let offset = 0;
  const expand = (mapped: SyncOrAsyncIterable<U>): void => {
    inner = rowsOf(mapped);
    // A callback can finish after its task was cancelled.
    if (closed) closeWithoutWaiting(inner);
  };
  const search = async (): Promise<RowStep<U>> => {
    while (!closed) {
      if (inner !== undefined) {
        const pending = inner.next();
        const step = isPromiseLike(pending) ? await pending : pending;
        if (!step.done) return step;
        inner = undefined;
      }
      const checkpoint = taskCheckpoint(signal, inputs++);
      if (checkpoint !== undefined) {
        await checkpoint;
        if (closed) break;
      }
      const pending = parent.next();
      const step = isPromiseLike(pending) ? await pending : pending;
      if (step.done) return finishedStep;
      const mapped = mapper(step.value);
      expand(isPromiseLike(mapped) ? await mapped : mapped);
    }
    return finishedStep;
  };
  const afterInner = async (pending: Promise<RowStep<U>>): Promise<RowStep<U>> => {
    const step = await pending;
    if (!step.done) return step;
    inner = undefined;
    return search();
  };
  const afterParent = async (pending: Promise<RowStep<T>>): Promise<RowStep<U>> => {
    const step = await pending;
    if (step.done) return finishedStep;
    const mapped = mapper(step.value);
    expand(isPromiseLike(mapped) ? await mapped : mapped);
    return search();
  };
  const afterMapper = async (
    pending: Promise<SyncOrAsyncIterable<U>>,
  ): Promise<RowStep<U>> => {
    expand(await pending);
    return search();
  };
  const next = (): MaybePromise<RowStep<U>> => {
    for (;;) {
      // Read ordinary arrays directly without allocating an iterator for each input.
      if (array !== undefined) {
        if (offset < array.length) return rowStep(array[offset++] as MaybePromise<U>);
        array = undefined;
      }
      if (inner !== undefined) {
        const step = inner.next();
        if (isPromiseLike(step)) return afterInner(step);
        if (!step.done) return step;
        inner = undefined;
      }
      const checkpoint = taskCheckpoint(signal, inputs++);
      if (checkpoint !== undefined) return checkpoint.then(search);
      const step = parent.next();
      if (isPromiseLike(step)) return afterParent(step);
      if (step.done) return finishedStep;
      const mapped = mapper(step.value);
      if (isPromiseLike(mapped)) return afterMapper(mapped);
      if (Array.isArray(mapped) && mapped[Symbol.iterator] === Array.prototype[Symbol.iterator]) {
        array = mapped;
        offset = 0;
      } else {
        expand(mapped);
      }
    }
  };
  return {
    next() {
      // One input row can expand into any number of output rows.
      const checkpoint = taskCheckpoint(signal, requests++);
      return checkpoint === undefined ? next() : checkpoint.then(next);
    },
    return() {
      closed = true;
      array = undefined;
      if (inner === undefined) return parent.return?.();
      return closeInOrder(inner, parent);
    },
  };
}

async function closeInOrder(
  inner: RowIterator<unknown>,
  parent: RowIterator<unknown>,
): Promise<void> {
  try {
    await inner.return?.();
  } finally {
    await parent.return?.();
  }
}

/** Closes rows after an error without hiding that error. */
async function closeAfterFailure(rows: RowIterator<unknown>): Promise<void> {
  try {
    await rows.return?.();
  } catch {
    // The failure that stopped the pipeline is reported instead.
  }
}

/** Starts cleanup for a cancelled task, which must not wait for it. */
export function closeWithoutWaiting(rows: RowIterator<unknown>): void {
  void closeAfterFailure(rows);
}

/** Passes every row to a visitor, waiting only for steps that are asynchronous. */
export async function drainRows<T>(
  values: AsyncIterable<T>,
  signal: AbortSignal,
  visit: (value: T) => unknown,
): Promise<void> {
  const rows = rowsOf(values);
  let requests = 0;
  try {
    for (;;) {
      const checkpoint = taskCheckpoint(signal, requests++);
      if (checkpoint !== undefined) await checkpoint;
      const pending = rows.next();
      let step: RowStep<T>;
      if (isPromiseLike(pending)) {
        step = await pending;
        signal.throwIfAborted();
      } else {
        step = pending;
      }
      if (step.done) break;
      const visited = visit(step.value);
      if (isPromiseLike(visited)) {
        await visited;
        signal.throwIfAborted();
      }
    }
  } catch (error) {
    if (signal.aborted) closeWithoutWaiting(rows);
    else await closeAfterFailure(rows);
    throw error;
  }
  signal.throwIfAborted();
}
