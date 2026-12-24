import { randomUUID } from 'node:crypto';
import { readFile, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { deserialize, serialize } from 'node:v8';
import { collectAsync, waitWithSignal, type EvaluationContext } from './execution.js';
import { SparkError } from './errors.js';
import { requirePlainValue } from './shuffle-value.js';
import { createOwnedTemporaryDirectory } from './temp-directory.js';

type CacheBlock<T> =
  | { readonly kind: 'memory'; readonly rows: readonly T[] }
  | { readonly kind: 'disk'; readonly path: string };

interface CacheEntry<T> {
  readonly result: Promise<CacheBlock<T>>;
  readonly signal: AbortSignal;
}

/** Persists partitions on the driver, sharing in-flight computations. */
export class PartitionCache<T> {
  readonly #entries = new Map<number, CacheEntry<T>>();
  readonly #pending = new Set<Promise<unknown>>();
  readonly #baseDirectory: string | undefined;
  readonly #memoryLimit: number;
  #memoryUsed = 0;
  #directory: Promise<string> | undefined;
  #closing: Promise<void> | undefined;

  constructor(baseDirectory: string | undefined, memoryLimit: number) {
    this.#baseDirectory = baseDirectory;
    this.#memoryLimit = memoryLimit;
  }

  get(
    partitionId: number,
    evaluation: EvaluationContext,
    compute: () => AsyncIterable<T>,
  ): Promise<readonly T[]> {
    return this.#track(this.#get(partitionId, evaluation, compute));
  }

  async #get(
    partitionId: number,
    evaluation: EvaluationContext,
    compute: () => AsyncIterable<T>,
  ): Promise<readonly T[]> {
    for (;;) {
      evaluation.signal.throwIfAborted();
      if (this.#closing !== undefined) return collectAsync(compute(), evaluation.signal);
      let entry = this.#entries.get(partitionId);
      if (entry === undefined) {
        const result = this.#track(evaluation.runInOwnSlot(async () => {
          const rows = await waitWithSignal(
            collectAsync(compute(), evaluation.signal), evaluation.signal,
          );
          return this.#store(partitionId, rows);
        }));
        entry = { result, signal: evaluation.signal };
        this.#entries.set(partitionId, entry);
        const created = entry;
        void result.catch(() => {
          if (this.#entries.get(partitionId) === created) this.#entries.delete(partitionId);
        });
      }
      let loaded = false;
      try {
        const block = await evaluation.waitFor(waitWithSignal(entry.result, evaluation.signal));
        loaded = true;
        const rows = block.kind === 'memory' ? block.rows :
          deserialize(await readFile(block.path, { signal: evaluation.signal })) as readonly T[];
        evaluation.signal.throwIfAborted();
        return rows;
      } catch (error) {
        evaluation.signal.throwIfAborted();
        if (this.#entries.get(partitionId) === entry) this.#entries.delete(partitionId);
        const missing = loaded && error !== null && typeof error === 'object' &&
          'code' in error && error.code === 'ENOENT';
        // Another action's failure is its own. This action computes the partition again.
        if (entry.signal === evaluation.signal && !missing) throw error;
      }
    }
  }

  async #store(partitionId: number, rows: readonly T[]): Promise<CacheBlock<T>> {
    if (this.#closing !== undefined) return { kind: 'memory', rows };
    let bytes: Buffer;
    try {
      bytes = serialize(rows);
    } catch (error) {
      throw new SparkError('TASK_FAILED', 'Persisted partitions must be serializable', { cause: error });
    }
    if (bytes.length <= this.#memoryLimit - this.#memoryUsed) {
      this.#memoryUsed += bytes.length;
      return { kind: 'memory', rows };
    }
    requirePlainValue(rows);
    this.#directory ??= createOwnedTemporaryDirectory(this.#baseDirectory, 'spark-typescript-cache-');
    const directory = await this.#directory;
    const path = join(directory, `${partitionId}-${randomUUID()}.block`);
    await writeFile(path, bytes, { flag: 'wx' });
    return { kind: 'disk', path };
  }

  #track<U>(work: Promise<U>): Promise<U> {
    this.#pending.add(work);
    const finish = (): void => { this.#pending.delete(work); };
    void work.then(finish, finish);
    return work;
  }

  close(): Promise<void> {
    if (this.#closing !== undefined) return this.#closing;
    // Defer cleanup until any reads and writes already in progress have settled.
    this.#closing = Promise.resolve().then(async () => {
      while (this.#pending.size > 0) await Promise.allSettled(this.#pending);
      this.#entries.clear();
      const directory = await this.#directory?.catch(() => undefined);
      if (directory !== undefined) await rm(directory, { recursive: true, force: true });
    });
    return this.#closing;
  }
}
