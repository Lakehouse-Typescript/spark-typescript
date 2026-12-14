import { mkdtemp, mkdir, readFile, rename, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { randomUUID } from 'node:crypto';
import { SparkError, invalidArgument } from './errors.js';

export interface ShuffleBlockAddress {
  readonly contextId: string;
  readonly shuffleId: string;
  readonly mapPartitionId: number;
  readonly attemptNumber: number;
  readonly reducePartitionId: number;
}

/** Executor-local storage for shuffle map outputs. */
export class ShuffleBlockStore {
  readonly #directory: string;
  #closed = false;

  private constructor(directory: string) {
    this.#directory = directory;
  }

  static async create(baseDirectory?: string): Promise<ShuffleBlockStore> {
    let base = tmpdir();
    if (baseDirectory !== undefined) {
      if (typeof baseDirectory !== 'string' || baseDirectory.trim().length === 0) {
        throw invalidArgument('Shuffle directory must be a non-empty path');
      }
      base = resolve(baseDirectory);
      await mkdir(base, { recursive: true });
    }
    return new ShuffleBlockStore(await mkdtemp(join(base, 'spark-typescript-worker-')));
  }

  async write(address: ShuffleBlockAddress, value: Uint8Array): Promise<void> {
    this.#assertOpen();
    const path = this.#blockPath(address);
    await mkdir(dirname(path), { recursive: true });
    const temporaryPath = `${path}.${randomUUID()}.tmp`;
    try {
      await writeFile(temporaryPath, value, { flag: 'wx' });
      await rename(temporaryPath, path);
    } catch (error) {
      await rm(temporaryPath, { force: true });
      throw error;
    }
  }

  async read(address: ShuffleBlockAddress): Promise<Buffer | undefined> {
    this.#assertOpen();
    try {
      return await readFile(this.#blockPath(address));
    } catch (error) {
      if (error !== null && typeof error === 'object' && 'code' in error &&
        error.code === 'ENOENT') return undefined;
      throw error;
    }
  }

  async deleteShuffle(contextId: string, shuffleId: string): Promise<void> {
    this.#assertOpen();
    validateIdentifier(contextId, 'contextId');
    validateIdentifier(shuffleId, 'shuffleId');
    await rm(join(this.#directory, contextId, shuffleId), {
      recursive: true,
      force: true,
    });
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    await rm(this.#directory, { recursive: true, force: true });
  }

  #blockPath(address: ShuffleBlockAddress): string {
    this.#assertOpen();
    validateAddress(address);
    return join(
      this.#directory,
      address.contextId,
      address.shuffleId,
      String(address.mapPartitionId),
      String(address.attemptNumber),
      `${address.reducePartitionId}.block`,
    );
  }

  #assertOpen(): void {
    if (this.#closed) {
      throw new SparkError('CONTEXT_STOPPED', 'Shuffle block store has been closed');
    }
  }
}

export function validateShuffleBlockAddress(value: unknown): asserts value is ShuffleBlockAddress {
  validateAddress(value as ShuffleBlockAddress);
}

function validateAddress(address: ShuffleBlockAddress): void {
  if (address === null || typeof address !== 'object') {
    throw invalidArgument('Shuffle block address must be an object');
  }
  validateIdentifier(address.contextId, 'contextId');
  validateIdentifier(address.shuffleId, 'shuffleId');
  for (const [name, value] of [
    ['mapPartitionId', address.mapPartitionId],
    ['attemptNumber', address.attemptNumber],
    ['reducePartitionId', address.reducePartitionId],
  ] as const) {
    if (!Number.isSafeInteger(value) || value < 0) {
      throw invalidArgument(`Shuffle block ${name} must be a non-negative safe integer`);
    }
  }
}

function validateIdentifier(value: unknown, name: string): asserts value is string {
  if (typeof value !== 'string' || !/^[A-Za-z0-9_-]{1,128}$/u.test(value)) {
    throw invalidArgument(`Shuffle block ${name} is invalid`);
  }
}
