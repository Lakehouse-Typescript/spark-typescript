import { inspect } from 'node:util';
import { invalidArgument, SparkError } from './errors.js';
import type { RemoteTaskFailure } from './remote-task.js';
import { queuedPadding } from './remote-validation.js';

const refusedCodes = new Set([
  'ECONNREFUSED', 'ENOTFOUND', 'EAI_AGAIN', 'EHOSTUNREACH', 'ENETUNREACH',
  'UND_ERR_CONNECT_TIMEOUT',
]);

/**
 * A request that failed without a response from the executor.
 * @internal
 */
export class ExecutorConnectionError extends SparkError {
  /** Whether the executor cannot have received the request. */
  readonly refused: boolean;

  constructor(endpoint: string, cause: unknown) {
    const { message, code } = rootCause(cause);
    super('TASK_FAILED', `Executor ${endpoint} is unreachable: ${message}`, { cause });
    this.refused = code !== undefined && refusedCodes.has(code);
  }
}

/**
 * A task needs broadcast values that its executor no longer has.
 * @internal
 */
export class MissingBroadcastError extends SparkError {
  constructor(message: string, readonly ids: readonly number[]) {
    super('TASK_FAILED', message);
  }
}

/** Finds the network error that `fetch()` wraps in its own. */
function rootCause(error: unknown): { readonly message: string; readonly code?: string } {
  let current = error;
  for (;;) {
    if (!(current instanceof Error)) return { message: inspect(current) };
    const inner: unknown = current instanceof AggregateError && current.errors.length > 0
      ? current.errors[0]
      : current.cause;
    if (!(inner instanceof Error)) break;
    current = inner;
  }
  const { code } = current as NodeJS.ErrnoException;
  return { message: current.message, ...(typeof code === 'string' ? { code } : {}) };
}

/** Describes a response that carries no task result. */
export function executorResponseError(
  endpoint: string,
  status: number,
  body: Buffer,
  { subject = '', advice = '' }: { readonly subject?: string; readonly advice?: string } = {},
): SparkError {
  let text = body.toString('utf8');
  try {
    const parsed = JSON.parse(text) as { readonly error?: unknown };
    if (typeof parsed.error === 'string') text = parsed.error;
  } catch {
    // Proxies answer with plain text or HTML.
  }
  const message = `Executor ${endpoint} returned HTTP ${status}${subject}` +
    `${text.length === 0 ? '' : `: ${text.slice(0, 500)}`}${advice}`;
  return [400, 401, 404, 413].includes(status)
    ? invalidArgument(message)
    : new SparkError('TASK_FAILED', message);
}

/** Rebuilds the error that a callback threw on the executor. */
export function remoteCause(failure: Partial<RemoteTaskFailure> | undefined): Error | undefined {
  if (failure === undefined) return undefined;
  const error = new Error(failure.message ?? 'Unknown error');
  if (failure.name !== undefined) error.name = failure.name;
  if (failure.stack !== undefined) error.stack = failure.stack;
  return error;
}

/** Limits how long one attempt of a task may run on an executor. */
export class TaskDeadline {
  readonly #controller = new AbortController();
  readonly #timeoutMs: number;
  readonly #createError: () => SparkError;
  #timer: NodeJS.Timeout | undefined;

  /** A timeout of zero disables the deadline. */
  constructor(timeoutMs: number, createError: () => SparkError) {
    this.#timeoutMs = timeoutMs;
    this.#createError = createError;
  }

  get signal(): AbortSignal {
    return this.#controller.signal;
  }

  /** Starts the time again from zero. */
  start(): void {
    this.stop();
    if (this.#timeoutMs === 0) return;
    this.#timer = setTimeout(() => this.#controller.abort(this.#createError()), this.#timeoutMs);
    this.#timer.unref();
  }

  stop(): void {
    clearTimeout(this.#timer);
    this.#timer = undefined;
  }
}

/** Reads the reply to a queued task, whose deadline starts when the task does. */
export async function receiveQueuedTask(
  response: Response,
  deadline: TaskDeadline,
): Promise<Buffer> {
  deadline.stop();
  let queued = true;
  const chunks: Uint8Array[] = [];
  for await (const chunk of response.body as unknown as AsyncIterable<Uint8Array>) {
    if (queued && chunk.some((byte) => byte !== queuedPadding)) {
      queued = false;
      deadline.start();
    }
    chunks.push(chunk);
  }
  return Buffer.concat(chunks);
}

/** Tracks which executors answer, so tasks go to those that do. */
export class ExecutorHealth {
  readonly #urls: readonly string[];
  readonly #lost = new Set<string>();
  readonly #controllers = new Map<string, AbortController>();

  constructor(urls: readonly string[]) {
    this.#urls = urls;
  }

  /**
   * Returns the first executor at or after an index that works and is not
   * excluded. A lost executor is better than none, because it may be back.
   */
  select(index: number, ...excluded: readonly (string | undefined)[]): string {
    const candidates = this.#urls.map((_, offset) =>
      this.#urls[(index + offset) % this.#urls.length]!);
    const allowed = candidates.filter((url) => !excluded.includes(url));
    return allowed.find((url) => !this.#lost.has(url)) ??
      candidates.find((url) => !this.#lost.has(url)) ?? allowed[0] ?? candidates[0]!;
  }

  isLost(url: string): boolean {
    return this.#lost.has(url);
  }

  /** Fires when an executor stops responding while requests to it are open. */
  lostSignal(url: string): AbortSignal {
    let controller = this.#controllers.get(url);
    if (controller === undefined) {
      controller = new AbortController();
      this.#controllers.set(url, controller);
    }
    return controller.signal;
  }

  /** Prefers other executors for new tasks, but lets open requests continue. */
  avoid(url: string): void {
    this.#lost.add(url);
  }

  lose(url: string, reason: unknown): void {
    this.#lost.add(url);
    this.#controllers.get(url)?.abort(reason);
    this.#controllers.delete(url);
  }

  recover(url: string): void {
    this.#lost.delete(url);
  }
}
