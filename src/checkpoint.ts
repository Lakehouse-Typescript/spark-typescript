import { Readable } from 'node:stream';
import type { RemotePath } from './file-system.js';
import { randomUUID } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { open, rm, rename } from 'node:fs/promises';
import { basename, dirname, join } from 'node:path';
import { deserialize, serialize } from 'node:v8';
import { crc32 } from 'node:zlib';
import { SparkError } from './errors.js';
import { drainRows, flatMapRows, rowsOf, RowStream } from './rows.js';
import { requirePlainValue } from './shuffle-value.js';
import type { TaskContext } from './execution.js';

/*
 * A checkpoint file starts with a signature. Each row follows as its length, its
 * checksum and its bytes. The file ends with a zero length, the checksum of the
 * row count and the row count, so that a shortened file is noticed.
 */
const signature = Buffer.from('SPARKTS2');
const frameHeaderBytes = 8;
const rowCountBytes = 8;
const writeBufferBytes = 256 * 1024;

export async function writeCheckpointPartition<T>(
  directory: string,
  numPartitions: number,
  taskContext: TaskContext,
  values: AsyncIterable<T>,
): Promise<void> {
  const fileName = checkpointPartitionName(taskContext.partitionId, numPartitions);
  const destination = join(directory, fileName);
  return writeCheckpointFile(destination, taskContext, values);
}

export async function writeCheckpointFile<T>(
  destination: string, taskContext: TaskContext, values: AsyncIterable<T>,
): Promise<void> {
  const temporary = join(dirname(destination), `.${basename(destination)}.${randomUUID()}.tmp`);
  const output = await open(temporary, 'wx');
  let closed = false;
  let published = false;
  try {
    await encodeCheckpoint(taskContext, values, bytes => writeFully(output, bytes));
    await output.sync();
    await output.close();
    closed = true;
    await rm(destination, { force: true });
    await rename(temporary, destination);
    published = true;
  } finally {
    if (!closed) await output.close().catch(() => undefined);
    if (!published) await rm(temporary, { force: true });
  }
}

function frameHeader(length: number, payload: Buffer): Buffer {
  const header = Buffer.allocUnsafe(frameHeaderBytes);
  header.writeUInt32BE(length, 0);
  header.writeUInt32BE(crc32(payload), 4);
  return header;
}

export function readCheckpointPartition<T>(
  directory: string | RemotePath,
  numPartitions: number,
  partitionId: number,
  signal: AbortSignal,
): RowStream<T> {
  const name = checkpointPartitionName(partitionId, numPartitions);
  return decodeCheckpointPartition(partitionId, signal, () => typeof directory === 'string'
    ? createReadStream(join(directory, name), { highWaterMark: writeBufferBytes })
    : Readable.from(directory.fs.read(directory.path + '/' + name, signal), { objectMode: false }));
}

export function decodeCheckpointPartition<T>(
  partitionId: number, signal: AbortSignal, openInput: () => Readable,
): RowStream<T> {
  return new RowStream(flatMapRows(
    rowsOf(readFrames(openInput, partitionId, signal)),
    (payloads) => payloads.map((payload) => {
      try {
        return deserialize(payload) as T;
      } catch (error) {
        throw checkpointError(partitionId, 'contains an invalid value', error);
      }
    }),
    signal,
  ));
}

function checkpointError(partitionId: number, problem: string, cause?: unknown): SparkError {
  return new SparkError(
    'TASK_FAILED',
    `Checkpoint partition ${partitionId} ${problem}`,
    cause === undefined ? undefined : { cause },
  );
}

/** Yields the checked payloads that each chunk of the file completes. */
async function* readFrames(
  openInput: () => Readable,
  partitionId: number,
  signal: AbortSignal,
): AsyncGenerator<Buffer[], void, unknown> {
  const input = openInput();
  let chunks: Buffer[] = [];
  let available = 0;
  let needed = signature.length;
  let started = false;
  let finished = false;
  let rowCount = 0n;
  try {
    for await (const chunk of input as AsyncIterable<Buffer>) {
      signal.throwIfAborted();
      chunks.push(chunk);
      available += chunk.length;
      if (available < needed) continue;
      const data = chunks.length === 1 ? chunk : Buffer.concat(chunks, available);
      const payloads: Buffer[] = [];
      let offset = 0;
      while (data.length - offset >= needed) {
        if (finished) throw checkpointError(partitionId, 'has data after its end');
        if (!started) {
          if (!data.subarray(0, signature.length).equals(signature)) {
            throw checkpointError(partitionId, 'is not a checkpoint file of this version');
          }
          started = true;
          offset = signature.length;
          needed = frameHeaderBytes;
          continue;
        }
        const length = data.readUInt32BE(offset);
        const size = length === 0 ? rowCountBytes : length;
        needed = frameHeaderBytes + size;
        if (data.length - offset < needed) break;
        const payload = data.subarray(offset + frameHeaderBytes, offset + needed);
        if (crc32(payload) !== data.readUInt32BE(offset + 4)) {
          throw checkpointError(partitionId, 'has a damaged row');
        }
        offset += needed;
        needed = frameHeaderBytes;
        if (length > 0) {
          payloads.push(payload);
          rowCount += 1n;
        } else {
          if (payload.readBigUInt64BE() !== rowCount) {
            throw checkpointError(partitionId, 'has missing rows');
          }
          finished = true;
          needed = 1;
        }
      }
      chunks = offset === data.length ? [] : [data.subarray(offset)];
      available = data.length - offset;
      if (payloads.length > 0) yield payloads;
    }
    if (!finished) throw checkpointError(partitionId, 'is incomplete');
  } finally {
    input.destroy();
  }
}

export function checkpointPartitionName(
  partitionId: number,
  numPartitions: number,
): string {
  const width = Math.max(5, String(numPartitions - 1).length);
  return `part-${String(partitionId).padStart(width, '0')}`;
}

async function writeFully(
  output: Awaited<ReturnType<typeof open>>,
  value: Buffer,
): Promise<void> {
  let offset = 0;
  while (offset < value.length) {
    const result = await output.write(value, offset, value.length - offset, null);
    if (result.bytesWritten === 0) {
      throw new SparkError('TASK_FAILED', 'Checkpoint write made no progress');
    }
    offset += result.bytesWritten;
  }
}

export async function encodeCheckpoint<T>(
  taskContext: TaskContext, values: AsyncIterable<T>, write: (bytes: Buffer) => Promise<void>,
): Promise<void> {
  let pending: Buffer[] = [signature];
  let pendingBytes = signature.length;
  let rowCount = 0n;
  const flush = async (): Promise<void> => {
    const bytes = Buffer.concat(pending, pendingBytes);
    pending = [];
    pendingBytes = 0;
    await write(bytes);
  };
  await drainRows(values, taskContext.signal, (value) => {
    requirePlainValue(value);
    const payload = serialize(value);
    if (payload.length > 0xffff_ffff) {
      throw new SparkError(
        'TASK_FAILED',
        `Checkpoint value in partition ${taskContext.partitionId} is too large`,
      );
    }
    pending.push(frameHeader(payload.length, payload), payload);
    pendingBytes += frameHeaderBytes + payload.length;
    rowCount += 1n;
    return pendingBytes >= writeBufferBytes ? flush() : undefined;
  });
  const footer = Buffer.alloc(rowCountBytes);
  footer.writeBigUInt64BE(rowCount);
  pending.push(frameHeader(0, footer), footer);
  pendingBytes += frameHeaderBytes + footer.length;
  await flush();
}
