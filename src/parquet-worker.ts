import { streamParquet } from 'parquet-typescript';
import type { WorkerFileReader } from './file-input.js';
import { invalidArgument } from './errors.js';

export async function* parquetWorkerRows(
  uri: string, size: number, columns: readonly string[], readFile: WorkerFileReader, signal: AbortSignal,
) {
  const file = {
    size,
    async read(offset: number, length: number, request?: AbortSignal) {
      signal.throwIfAborted();
      request?.throwIfAborted();
      if (!Number.isSafeInteger(offset) || !Number.isSafeInteger(length) ||
          offset < 0 || length < 0 || length > size - offset) throw invalidArgument('Invalid Parquet byte range');
      const bytes = Buffer.allocUnsafe(length);
      let position = 0;
      for await (const chunk of readFile(uri, [offset, offset + length])) {
        signal.throwIfAborted();
        request?.throwIfAborted();
        if (chunk.length > length - position) throw invalidArgument('Oversized Parquet range response');
        bytes.set(chunk, position);
        position += chunk.length;
      }
      if (position !== length) throw invalidArgument('Incomplete Parquet range response');
      return bytes;
    },
  };
  for await (const row of streamParquet(file, { columns, signal })) {
    signal.throwIfAborted();
    yield columns.map(name => row[name]);
  }
}
