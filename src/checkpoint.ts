import { randomUUID } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { open, rm, rename } from 'node:fs/promises';
import { join } from 'node:path';
import { deserialize, serialize } from 'node:v8';
import { SparkError } from './errors.js';
import type { TaskContext } from './execution.js';

export async function writeCheckpointPartition<T>(
  directory: string,
  numPartitions: number,
  taskContext: TaskContext,
  values: AsyncIterable<T>,
): Promise<void> {
  const fileName = checkpointPartitionName(taskContext.partitionId, numPartitions);
  const destination = join(directory, fileName);
  const temporary = join(directory, `.${fileName}.${randomUUID()}.tmp`);
  const output = await open(temporary, 'wx');
  let closed = false;
  let published = false;
  try {
    for await (const value of values) {
      taskContext.signal.throwIfAborted();
      const payload = serialize(value);
      if (payload.length > 0xffff_ffff) {
        throw new SparkError(
          'TASK_FAILED',
          `Checkpoint value in partition ${taskContext.partitionId} is too large`,
        );
      }
      const frame = Buffer.allocUnsafe(4 + payload.length);
      frame.writeUInt32BE(payload.length, 0);
      payload.copy(frame, 4);
      await writeFully(output, frame);
    }
    taskContext.signal.throwIfAborted();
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

export async function* readCheckpointPartition<T>(
  directory: string,
  numPartitions: number,
  partitionId: number,
  signal: AbortSignal,
): AsyncGenerator<T, void, unknown> {
  const fileName = checkpointPartitionName(partitionId, numPartitions);
  const filePath = join(directory, fileName);
  const input = createReadStream(filePath);
  const header = Buffer.allocUnsafe(4);
  let headerBytes = 0;
  let payloadLength: number | undefined;
  let payloadBytes = 0;
  let payloadChunks: Buffer[] = [];

  try {
    for await (const chunk of input) {
      signal.throwIfAborted();
      let offset = 0;
      while (offset < chunk.length) {
        if (payloadLength === undefined) {
          const size = Math.min(4 - headerBytes, chunk.length - offset);
          chunk.copy(header, headerBytes, offset, offset + size);
          headerBytes += size;
          offset += size;
          if (headerBytes === 4) {
            payloadLength = header.readUInt32BE(0);
            if (payloadLength === 0) {
              throw new SparkError(
                'TASK_FAILED',
                `Checkpoint partition ${partitionId} contains an empty frame`,
              );
            }
            payloadBytes = 0;
            payloadChunks = [];
          }
          continue;
        }

        const size = Math.min(payloadLength - payloadBytes, chunk.length - offset);
        payloadChunks.push(chunk.subarray(offset, offset + size));
        payloadBytes += size;
        offset += size;
        if (payloadBytes === payloadLength) {
          const payload = payloadChunks.length === 1
            ? payloadChunks[0]!
            : Buffer.concat(payloadChunks, payloadLength);
          let value: unknown;
          try {
            value = deserialize(payload);
          } catch (error) {
            throw new SparkError(
              'TASK_FAILED',
              `Checkpoint partition ${partitionId} contains an invalid value`,
              { cause: error },
            );
          }
          headerBytes = 0;
          payloadLength = undefined;
          payloadBytes = 0;
          payloadChunks = [];
          signal.throwIfAborted();
          yield value as T;
        }
      }
    }

    if (headerBytes !== 0 || payloadLength !== undefined) {
      throw new SparkError(
        'TASK_FAILED',
        `Checkpoint partition ${partitionId} ended with an incomplete value`,
      );
    }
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
