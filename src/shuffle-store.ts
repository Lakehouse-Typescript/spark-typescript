import { mkdir, open, readFile, rename, rm } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { SparkError, invalidArgument } from './errors.js';
import { createOwnedTemporaryDirectory } from './temp-directory.js';

export interface ShuffleBlockAddress {
  readonly contextId: string;
  readonly shuffleId: string;
  readonly mapPartitionId: number;
  readonly attemptNumber: number;
  readonly reducePartitionId: number;
  readonly chunkIndex?: number;
}

export interface ShuffleBlockSlice {
  readonly address: ShuffleBlockAddress;
  readonly offset: number;
  readonly length: number;
}

/** Executor-local storage for shuffle map outputs. */
export class ShuffleBlockStore {
  /** @internal */
  readonly directory: string;
  #closed = false;

  private constructor(directory: string) {
    this.directory = directory;
  }

  static async create(baseDirectory?: string): Promise<ShuffleBlockStore> {
    if (baseDirectory !== undefined &&
      (typeof baseDirectory !== 'string' || baseDirectory.trim().length === 0)) {
      throw invalidArgument('Shuffle directory must be a non-empty path');
    }
    return new ShuffleBlockStore(
      await createOwnedTemporaryDirectory(baseDirectory, 'spark-typescript-worker-'),
    );
  }

  /** Opens a store that another thread of this process owns. */
  static attach(directory: string): ShuffleBlockStore {
    return new ShuffleBlockStore(directory);
  }

  async write(address: ShuffleBlockAddress, value: Uint8Array): Promise<void> {
    await this.writeParts(address, [value]);
  }

  async writeParts(
    address: ShuffleBlockAddress,
    parts: Iterable<Uint8Array> | AsyncIterable<Uint8Array>,
  ): Promise<readonly { readonly offset: number; readonly length: number }[]> {
    this.#assertOpen();
    const path = this.#blockPath(address);
    const slices: { offset: number; length: number }[] = [];
    await mkdir(dirname(path), { recursive: true });
    const temporaryPath = `${path}.${randomUUID()}.tmp`;
    let handle: Awaited<ReturnType<typeof open>> | undefined;
    let totalLength = 0;
    try {
      handle = await open(temporaryPath, 'wx');
      for await (const part of parts) {
        if (!(part instanceof Uint8Array)) {
          throw invalidArgument('Shuffle block parts must be byte arrays');
        }
        if (!Number.isSafeInteger(totalLength + part.byteLength)) {
          throw invalidArgument('Shuffle block parts exceed the safe byte range');
        }
        let written = 0;
        while (written < part.byteLength) {
          const result = await handle.write(
            part,
            written,
            part.byteLength - written,
            totalLength + written,
          );
          if (result.bytesWritten === 0) {
            throw new SparkError('TASK_FAILED', 'Unable to write shuffle block part');
          }
          written += result.bytesWritten;
        }
        slices.push({ offset: totalLength, length: part.byteLength });
        totalLength += part.byteLength;
      }
      if (slices.length === 0) {
        await handle.close();
        handle = undefined;
        await rm(temporaryPath, { force: true });
        return slices;
      }
      await handle.close();
      handle = undefined;
      await rename(temporaryPath, path);
    } catch (error) {
      await handle?.close();
      await rm(temporaryPath, { force: true });
      throw error;
    }
    return slices;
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

  async readPart(
    address: ShuffleBlockAddress,
    offset: number,
    length: number,
  ): Promise<Buffer | undefined> {
    this.#assertOpen();
    if (!Number.isSafeInteger(offset) || offset < 0 || !Number.isSafeInteger(length) || length < 0) {
      throw invalidArgument('Shuffle block slice bounds must be non-negative safe integers');
    }
    if (length === 0) return Buffer.alloc(0);
    const path = this.#blockPath(address);
    let handle: Awaited<ReturnType<typeof open>> | undefined;
    try {
      handle = await open(path, 'r');
      const result = Buffer.allocUnsafe(length);
      let bytesRead = 0;
      while (bytesRead < length) {
        const read = await handle.read(result, bytesRead, length - bytesRead, offset + bytesRead);
        if (read.bytesRead === 0) {
          throw new SparkError('TASK_FAILED', 'Shuffle block slice is truncated');
        }
        bytesRead += read.bytesRead;
      }
      return result;
    } catch (error) {
      if (error !== null && typeof error === 'object' && 'code' in error &&
        error.code === 'ENOENT') return undefined;
      throw error;
    } finally {
      await handle?.close();
    }
  }

  async *readFramedParts(
    address: ShuffleBlockAddress,
    offset: number,
    length: number,
  ): AsyncGenerator<Buffer, void, unknown> {
    this.#assertOpen();
    if (!Number.isSafeInteger(offset) || offset < 0 || !Number.isSafeInteger(length) || length < 0 ||
      !Number.isSafeInteger(offset + length)) {
      throw invalidArgument('Shuffle block slice bounds must be non-negative safe integers');
    }
    if (length === 0) return;
    const path = this.#blockPath(address);
    const file = await open(path, 'r');
    try {
      let position = offset;
      const end = offset + length;
      const readExactly = async (size: number): Promise<Buffer> => {
        const bytes = Buffer.allocUnsafe(size);
        let read = 0;
        while (read < size) {
          const result = await file.read(bytes, read, size - read, position + read);
          if (result.bytesRead === 0) {
            throw new SparkError('TASK_FAILED', 'Shuffle block frame is truncated');
          }
          read += result.bytesRead;
        }
        position += size;
        return bytes;
      };

      while (position < end) {
        if (end - position < 4) {
          throw new SparkError('TASK_FAILED', 'Shuffle block frame header is truncated');
        }
        const header = await readExactly(4);
        const size = header.readUInt32BE(0);
        if (size > end - position) {
          throw new SparkError('TASK_FAILED', 'Shuffle block frame exceeds its slice');
        }
        yield await readExactly(size);
      }
    } finally {
      await file.close();
    }
  }

  async deleteShuffle(contextId: string, shuffleId: string): Promise<void> {
    this.#assertOpen();
    validateIdentifier(contextId, 'contextId');
    validateIdentifier(shuffleId, 'shuffleId');
    await rm(join(this.directory, contextId, shuffleId), {
      recursive: true,
      force: true,
    });
  }

  /** Deletes all blocks that one attempt of a map task has written. */
  async deleteMapOutput(address: ShuffleBlockAddress): Promise<void> {
    await rm(dirname(this.#blockPath(address)), { recursive: true, force: true });
  }

  async deleteContext(contextId: string): Promise<void> {
    this.#assertOpen();
    validateIdentifier(contextId, 'contextId');
    await rm(join(this.directory, contextId), { recursive: true, force: true });
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    await rm(this.directory, { recursive: true, force: true });
  }

  #blockPath(address: ShuffleBlockAddress): string {
    this.#assertOpen();
    validateAddress(address);
    return join(
      this.directory,
      address.contextId,
      address.shuffleId,
      String(address.mapPartitionId),
      String(address.attemptNumber),
      address.chunkIndex === undefined || address.chunkIndex === 0
        ? `${address.reducePartitionId}.block`
        : `${address.reducePartitionId}.${address.chunkIndex}.block`,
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
    ...(address.chunkIndex === undefined ? [] : [['chunkIndex', address.chunkIndex] as const]),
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
