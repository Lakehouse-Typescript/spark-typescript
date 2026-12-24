import { Worker } from 'node:worker_threads';
import { isSparkErrorCode, SparkError } from './errors.js';
import { TaskScheduler } from './execution.js';
import {
  describeTaskFailure,
  type RemoteTaskFailure,
  type RemoteTaskReply,
  type ShuffleBlockRequest,
} from './remote-task.js';
import { isShuffleFetchFailure, ShuffleFetchError } from './shuffle-fetch.js';

/** How long a cancelled task may clean up before its thread is stopped. */
const cancellationGraceMs = 1_500;

export interface ThreadOptions {
  readonly shuffleDirectory: string;
  readonly maxRequestBytes: number;
  readonly maxResponseBytes: number;
}

export type ThreadCall =
  | { readonly kind: 'connector'; readonly id: number; readonly close: boolean;
      readonly source?: import('./remote.js').ConnectorPartition }
  | { readonly kind: 'beginUpload'; readonly uri: string; readonly attempt: string }
  | { readonly kind: 'writeUpload'; readonly bytes: Uint8Array }
  | { readonly kind: 'finishUpload' }
  | { readonly kind: 'upload'; readonly uri: string; readonly attempt: string }
  | { readonly kind: 'file'; readonly range?: readonly [number, number]; readonly id: number; readonly uri: string; readonly close: boolean }
  | { readonly kind: 'broadcast'; readonly contextId: string; readonly id: number }
  | { readonly kind: 'block'; readonly request: ShuffleBlockRequest };

export type HostReply =
  | { readonly ok: true; readonly bytes: Uint8Array | undefined }
  | { readonly ok: false; readonly error: RemoteTaskFailure };

export type ThreadMessage =
  | { readonly type: 'call'; readonly id: number; readonly call: ThreadCall }
  | { readonly type: 'result'; readonly reply: RemoteTaskReply; readonly retire: boolean };

export type WorkerMessage =
  | { readonly type: 'task'; readonly body: Uint8Array }
  | { readonly type: 'abort'; readonly reason: string }
  | { readonly type: 'reply'; readonly id: number; readonly reply: HostReply }
  | { readonly type: 'forget'; readonly contextId: string; readonly id: number };

/** Answers the requests that a task makes while it runs. */
export type ThreadCallHandler = (
  call: ThreadCall,
  signal: AbortSignal,
) => Promise<Uint8Array | undefined>;

export function receiveHostReply(reply: HostReply): Uint8Array | undefined {
  if (reply.ok) return reply.bytes;
  const { message, code, shuffleFetch } = reply.error;
  if (isShuffleFetchFailure(shuffleFetch)) throw new ShuffleFetchError(shuffleFetch, message);
  throw new SparkError(isSparkErrorCode(code) ? code : 'TASK_FAILED', message);
}

/** One thread that runs one task at a time. */
class TaskThread {
  readonly #worker: Worker;
  readonly #exited: Promise<void>;
  #settle: {
    readonly resolve: (result: { reply: RemoteTaskReply; retire: boolean }) => void;
    readonly reject: (error: unknown) => void;
  } | undefined;
  #handleCall: ((id: number, call: ThreadCall) => void) | undefined;
  #usable = true;

  constructor(options: ThreadOptions) {
    this.#worker = new Worker(new URL('./remote-task-thread.js', import.meta.url), {
      execArgv: [], workerData: options,
    });
    this.#worker.on('message', (message: ThreadMessage) => {
      if (message.type === 'call') this.#handleCall?.(message.id, message.call);
      else this.#settle?.resolve(message);
    });
    this.#worker.on('error', (error) => {
      this.#usable = false;
      this.#settle?.reject(new SparkError(
        'TASK_FAILED', `Remote task thread failed: ${error.message}`, { cause: error },
      ));
    });
    this.#exited = new Promise((resolve) => {
      this.#worker.once('exit', (code) => {
        this.#usable = false;
        this.#settle?.reject(new SparkError(
          'TASK_FAILED', `Remote task thread exited with code ${code}`,
        ));
        resolve();
      });
    });
  }

  get usable(): boolean {
    return this.#usable;
  }

  async run(
    body: Uint8Array,
    signal: AbortSignal,
    handleCall: ThreadCallHandler,
  ): Promise<RemoteTaskReply> {
    signal.throwIfAborted();
    this.#handleCall = (id, call) => {
      void handleCall(call, signal).then(
        (bytes) => this.#send({ type: 'reply', id, reply: { ok: true, bytes } }),
        (error: unknown) => this.#send({
          type: 'reply', id, reply: { ok: false, error: describeTaskFailure(error) },
        }),
      );
    };
    let timer: NodeJS.Timeout | undefined;
    const onAbort = (): void => {
      this.#send({ type: 'abort', reason: describeTaskFailure(signal.reason).message });
      timer = setTimeout(() => { void this.terminate(); }, cancellationGraceMs);
    };
    this.#worker.ref();
    try {
      const { reply, retire } = await new Promise<{
        reply: RemoteTaskReply; retire: boolean;
      }>((resolve, reject) => {
        this.#settle = { resolve, reject };
        this.#send({ type: 'task', body });
        signal.addEventListener('abort', onAbort, { once: true });
      });
      if (retire) this.#usable = false;
      return reply;
    } finally {
      signal.removeEventListener('abort', onAbort);
      if (timer !== undefined) clearTimeout(timer);
      this.#settle = undefined;
      this.#handleCall = undefined;
      this.#worker.unref();
    }
  }

  forget(contextId: string, id: number): void {
    this.#send({ type: 'forget', contextId, id });
  }

  async terminate(): Promise<void> {
    this.#usable = false;
    void this.#worker.terminate();
    await this.#exited;
  }

  #send(message: WorkerMessage): void {
    this.#worker.postMessage(message);
  }
}

/**
 * Runs remote tasks on threads, away from the worker's request handling. Each
 * driver has its own threads, so global state is never shared between drivers.
 */
export class RemoteTaskThreads {
  readonly #options: ThreadOptions;
  readonly #handleCall: ThreadCallHandler;
  readonly #maxThreads: number;
  readonly #slots: TaskScheduler;
  readonly #idle = new Map<string, TaskThread[]>();
  readonly #threads = new Map<TaskThread, string>();

  constructor(maxThreads: number, options: ThreadOptions, handleCall: ThreadCallHandler) {
    // Idle threads are kept for drivers that take turns, as new ones start slowly.
    this.#maxThreads = 2 * maxThreads;
    this.#slots = new TaskScheduler(maxThreads);
    this.#options = options;
    this.#handleCall = handleCall;
  }

  /** Reports when a task has to wait for a thread, and again when it starts. */
  async run(
    contextId: string,
    body: Uint8Array,
    signal: AbortSignal,
    onQueueChange: (queued: boolean) => void,
  ): Promise<RemoteTaskReply> {
    const waiting = this.#slots.acquire(signal);
    if (waiting !== undefined) {
      onQueueChange(true);
      await waiting;
    }
    try {
      signal.throwIfAborted();
      if (waiting !== undefined) onQueueChange(false);
      const thread = this.#take(contextId);
      try {
        return await thread.run(body, signal, this.#handleCall);
      } finally {
        if (thread.usable) this.#keep(contextId, thread);
        else void this.#stop(thread);
      }
    } finally {
      this.#slots.release();
    }
  }

  /** Drops a broadcast value that threads may have cached. */
  forgetBroadcast(contextId: string, id: number): void {
    for (const [thread, owner] of this.#threads) {
      if (owner === contextId && thread.usable) thread.forget(contextId, id);
    }
  }

  /** Stops the threads of a driver whose tasks have all finished. */
  async release(contextId: string): Promise<void> {
    this.#idle.delete(contextId);
    await Promise.all([...this.#threads]
      .filter(([, owner]) => owner === contextId)
      .map(([thread]) => this.#stop(thread)));
  }

  async close(): Promise<void> {
    this.#idle.clear();
    await Promise.all([...this.#threads.keys()].map((thread) => this.#stop(thread)));
  }

  #take(contextId: string): TaskThread {
    const available = this.#idle.get(contextId);
    for (let thread = available?.pop(); thread !== undefined; thread = available?.pop()) {
      if (thread.usable) return thread;
      void this.#stop(thread);
    }
    if (this.#threads.size >= this.#maxThreads) this.#stopIdleThread();
    const thread = new TaskThread(this.#options);
    this.#threads.set(thread, contextId);
    return thread;
  }

  #keep(contextId: string, thread: TaskThread): void {
    const available = this.#idle.get(contextId);
    if (available === undefined) this.#idle.set(contextId, [thread]);
    else available.push(thread);
  }

  #stopIdleThread(): void {
    for (const [contextId, available] of this.#idle) {
      const thread = available.shift();
      if (available.length === 0) this.#idle.delete(contextId);
      if (thread !== undefined) {
        void this.#stop(thread);
        return;
      }
    }
  }

  async #stop(thread: TaskThread): Promise<void> {
    this.#threads.delete(thread);
    await thread.terminate();
  }
}
