import { randomUUID } from 'node:crypto';
import { posix } from 'node:path';
import {
  visibleInputName, type SparkFileSystem, type SparkOutputFile, type StagedPart, type OutputMarker,
} from './file-system.js';

interface Status {
  getLen(): bigint;
  isDirectory(): boolean;
  isFile(): boolean;
  getPath(): { getName(): string };
}

/** Compatible with hadoop-typescript's HdfsFileSystem. */
export interface SparkHdfsClient<P> {
  getFileStatus(path: P): Promise<Status>;
  listStatus(path: P): Promise<Status[]>;
  open(path: P): Promise<{ seek(position: number): void; read(buffer: Uint8Array): Promise<number>; close(): Promise<void> }>;
  create(path: P, options: { overwrite: boolean }): Promise<{
    write(data: Uint8Array): Promise<void>; close(): Promise<void>;
  }>;
  mkdirs(path: P): Promise<boolean>;
  renameFile(from: P, to: P, overwrite: boolean): Promise<boolean>;
  delete(path: P, recursive: boolean): Promise<boolean>;
}

export function hdfsFileSystem<P>(client: SparkHdfsClient<P>, Path: new (path: string) => P): SparkFileSystem {
  return {
    async size(path, signal) {
      signal.throwIfAborted();
      return Number((await client.getFileStatus(new Path(path))).getLen());
    },
    async *readRange(path, start, end, signal) {
      const input = await client.open(new Path(path));
      try {
        input.seek(start);
        while (start < end) {
          signal.throwIfAborted();
          const buffer = Buffer.allocUnsafe(Math.min(256 * 1024, end - start));
          const count = await input.read(buffer);
          if (count <= 0) throw new Error('Truncated HDFS byte range');
          start += count;
          yield buffer.subarray(0, count);
        }
      } finally { await input.close(); }
    },
    async list(path, signal, options) {
      const files: string[] = [];
      async function visit(name: string, status: Status): Promise<void> {
        signal.throwIfAborted();
        if (status.isFile()) files.push(name);
        else if (status.isDirectory()) {
          for (const child of await client.listStatus(new Path(name))) {
            const base = child.getPath().getName();
            if (visibleInputName(base, options?.includePartitionDirectories && child.isDirectory())) {
              await visit(posix.join(name, base), child);
            }
          }
        }
      }
      await visit(path, await client.getFileStatus(new Path(path)));
      return files;
    },
    async *read(path, signal) {
      const input = await client.open(new Path(path));
      try {
        while (true) {
          signal.throwIfAborted();
          const buffer = Buffer.allocUnsafe(256 * 1024);
          const count = await input.read(buffer);
          if (count < 0) return;
          if (!count) throw new Error('HDFS read made no progress');
          yield buffer.subarray(0, count);
        }
      } finally { await input.close(); }
    },
    async openStage(path, signal) {
      signal.throwIfAborted();
      if (!await client.mkdirs(new Path(posix.dirname(path)))) throw new Error('Could not stage HDFS task');
      const output = await client.create(new Path(path), { overwrite: false });
      return {
        async write(bytes) { signal.throwIfAborted(); await output.write(bytes); },
        async finish() { signal.throwIfAborted(); await output.close(); },
        async abort() {
          try { await output.close(); } finally { await client.delete(new Path(path), false); }
        },
      };
    },
    async stagePart(path, file, signal) {
      if (!await client.mkdirs(new Path(posix.dirname(path)))) throw new Error('Could not stage HDFS task');
      await upload(path, file, signal);
    },
    async discardParts(path) { await client.delete(new Path(path), true); },
    async commitParts(path, parts, signal, marker) {
      await publish(path, [...parts, { name: '_SUCCESS', bytes: Buffer.from(marker) }], signal);
    },
    publish,
  };

  async function upload(path: string, file: SparkOutputFile | OutputMarker, signal: AbortSignal) {
    const output = await client.create(new Path(path), { overwrite: false });
    try {
      if ('bytes' in file) {
        if (file.bytes.length) await output.write(file.bytes);
      } else if (file.size) {
        for await (const chunk of file.open()) {
          signal.throwIfAborted();
          await output.write(chunk);
        }
      }
    } finally { await output.close(); }
  }

  async function publish(path: string, files: readonly (SparkOutputFile | StagedPart | OutputMarker)[], signal: AbortSignal) {
    const draft = posix.join(posix.dirname(path), '.spark-' + randomUUID());
    if (!await client.mkdirs(new Path(draft))) throw new Error('Could not stage HDFS output');
    try {
      for (const file of files) {
        signal.throwIfAborted();
        const target = posix.join(draft, file.name);
        if ('stagedPath' in file) {
          if (!await client.renameFile(new Path(file.stagedPath), new Path(target), false)) {
            throw new Error('Could not commit HDFS part');
          }
        } else await upload(target, file, signal);
      }
      signal.throwIfAborted();
      if (!await client.renameFile(new Path(draft), new Path(path), false)) {
        throw new Error('Output already exists: ' + path);
      }
    } catch (error) {
      await client.delete(new Path(draft), true);
      throw error;
    }
  }
}
