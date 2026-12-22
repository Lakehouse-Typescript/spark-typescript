import { deserialize, serialize } from 'node:v8';
import { Worker } from 'node:worker_threads';
import { isSparkErrorCode, SparkError } from './errors.js';
import { TaskScheduler, type TaskContext } from './execution.js';
import { copyShuffleValue } from './shuffle-value.js';
import type { RemoteFunctionDescriptor } from './remote.js';

export interface LocalThreadRequest {
  readonly mapper: RemoteFunctionDescriptor;
  readonly values: readonly unknown[];
  readonly task: {
    readonly jobId: number;
    readonly stageId: number;
    readonly partitionId: number;
    readonly attemptNumber: number;
  };
}

export type LocalThreadResponse =
  | { readonly ok: true; readonly values: readonly unknown[] }
  | { readonly ok: false; readonly message: string; readonly code?: unknown };

/** Runs batches on a bounded set of local worker threads. */
export class LocalThreadPool {
  readonly #slots: TaskScheduler;
  readonly #idle = new Set<Worker>();
  #closed = false;

  constructor(parallelism: number) {
    this.#slots = new TaskScheduler(parallelism);
  }

  async map<T, U>(
    mapper: RemoteFunctionDescriptor,
    values: readonly T[],
    task: TaskContext,
    signal: AbortSignal,
  ): Promise<U[]> {
    const waiting = this.#slots.acquire(signal);
    if (waiting !== undefined) await waiting;
    let worker: Worker | undefined;
    try {
      signal.throwIfAborted();
      if (this.#closed) throw new SparkError('CONTEXT_STOPPED', 'Local worker pool is closed');
      worker = this.#idle.values().next().value as Worker | undefined;
      if (worker === undefined) {
        const created = new Worker(new URL('./local-thread-worker.js', import.meta.url), { execArgv: [] });
        created.on('error', () => { this.#idle.delete(created); });
        created.on('exit', () => { this.#idle.delete(created); });
        worker = created;
      } else {
        this.#idle.delete(worker);
      }
      worker.ref();
      const request: LocalThreadRequest = {
        mapper,
        values: copyShuffleValue(values),
        task: {
          jobId: task.jobId,
          stageId: task.stageId,
          partitionId: task.partitionId,
          attemptNumber: task.attemptNumber,
        },
      };
      const result = await requestWorker(worker, serialize(request), signal);
      this.#idle.add(worker);
      worker.unref();
      return result as U[];
    } catch (error) {
      if (worker !== undefined) await worker.terminate();
      throw error;
    } finally {
      this.#slots.release();
    }
  }

  async close(): Promise<void> {
    this.#closed = true;
    const workers = [...this.#idle];
    this.#idle.clear();
    await Promise.allSettled(workers.map((worker) => worker.terminate()));
  }
}

function requestWorker(worker: Worker, request: Buffer, signal: AbortSignal): Promise<unknown[]> {
  signal.throwIfAborted();
  return new Promise((resolve, reject) => {
    const cleanup = (): void => {
      worker.removeListener('message', onMessage);
      worker.removeListener('error', onError);
      worker.removeListener('exit', onExit);
      signal.removeEventListener('abort', onAbort);
    };
    const onError = (error: Error): void => { cleanup(); reject(error); };
    const onExit = (code: number): void => {
      cleanup();
      reject(new SparkError('TASK_FAILED', `Local worker exited with code ${code}`));
    };
    const onAbort = (): void => { cleanup(); reject(signal.reason); };
    const onMessage = (message: Uint8Array): void => {
      cleanup();
      try {
        const response = deserialize(Buffer.from(message)) as LocalThreadResponse;
        if (response.ok && Array.isArray(response.values)) {
          resolve(response.values);
        } else if (!response.ok) {
          reject(new SparkError(isSparkErrorCode(response.code) ? response.code : 'TASK_FAILED', response.message));
        } else {
          reject(new SparkError('TASK_FAILED', 'Local worker returned an invalid response'));
        }
      } catch (error) {
        reject(error);
      }
    };
    worker.once('message', onMessage);
    worker.once('error', onError);
    worker.once('exit', onExit);
    signal.addEventListener('abort', onAbort, { once: true });
    try {
      worker.postMessage(request);
    } catch (error) {
      cleanup();
      reject(error);
    }
    if (signal.aborted) onAbort();
  });
}
