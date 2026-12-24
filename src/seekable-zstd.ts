import { Readable, pipeline } from 'node:stream';
import { constants, createZstdDecompress, zstdCompressSync } from 'node:zlib';
import type { FileRange, SparkFileSystem } from './file-system.js';
import type { WorkerFileReader } from './file-input.js';
import { splitZstdFrames } from './zstd-frames.js';

// https://github.com/facebook/zstd/blob/dev/contrib/seekable_format/zstd_seekable_compression_format.md
const tableMagic = 0x184d2a5e;
const footerMagic = 0x8f92eab1;
const blockBytes = 1024 * 1024;

export interface FrameRange {
  readonly offset: number;
  readonly decoded: number;
  readonly limit: number;
  readonly dataEnd: number;
}

export async function writeSeekable(
  values: AsyncIterable<unknown>, write: (bytes: Buffer) => Promise<void>, signal: AbortSignal,
): Promise<void> {
  const block = Buffer.allocUnsafe(blockBytes);
  let used = 0;
  let count = 0;
  const tables: Buffer[] = [];
  async function flush() {
    const compressed = zstdCompressSync(block.subarray(0, used), {
      params: { [constants.ZSTD_c_compressionLevel]: 1, [constants.ZSTD_c_checksumFlag]: 1 },
    });
    const offset = (count % 8192) * 8;
    if (!offset) tables.push(Buffer.allocUnsafe(65536));
    const table = tables.at(-1)!;
    table.writeUInt32LE(compressed.length, offset);
    table.writeUInt32LE(used, offset + 4);
    count++;
    used = 0;
    await write(compressed);
  }
  for await (const value of values) {
    signal.throwIfAborted();
    const bytes = Buffer.from(value as string);
    for (let i = 0; i < bytes.length;) {
      const n = bytes.copy(block, used, i);
      i += n;
      used += n;
      if (used === blockBytes) await flush();
    }
  }
  if (used || !count) await flush();
  const header = Buffer.alloc(8);
  header.writeUInt32LE(tableMagic);
  header.writeUInt32LE(count * 8 + 9, 4);
  await write(header);
  for (const [i, table] of tables.entries()) await write(table.subarray(0, (count - i * 8192) * 8));
  const footer = Buffer.alloc(9);
  footer.writeUInt32LE(count);
  footer.writeUInt32LE(footerMagic, 5);
  await write(footer);
}

export async function seekTable(fs: SparkFileSystem, path: string, size: number, signal: AbortSignal) {
  if (size < 17 || !fs.readRange) return;
  async function read(start: number, end: number) {
    const bytes = Buffer.allocUnsafe(end - start);
    let offset = 0;
    for await (const chunk of fs.readRange!(path, start, end, signal)) {
      bytes.set(chunk, offset);
      offset += chunk.length;
    }
    if (offset !== bytes.length) throw new Error('Truncated Zstandard seek table');
    return bytes;
  }
  const footer = await read(size - 9, size);
  if (footer.readUInt32LE(5) !== footerMagic) return;
  const count = footer.readUInt32LE();
  const width = footer[4]! & 128 ? 12 : 8;
  const dataEnd = size - 17 - count * width;
  if (dataEnd < 0 || (footer[4]! & 124)) throw new Error('Invalid Zstandard seek footer');
  const header = await read(dataEnd, dataEnd + 8);
  if (header.readUInt32LE() !== tableMagic || header.readUInt32LE(4) !== count * width + 9) {
    throw new Error('Invalid Zstandard seek header');
  }
  // Keep cumulative offsets in compact pages. Each request covers only index bytes.
  const pages: Float64Array[] = [];
  let compressed = 0;
  let decoded = 0;
  for (let first = 0; first < count; first += 65536) {
    const entries = Math.min(count - first, 65536);
    const start = dataEnd + 8 + first * width;
    const bytes = await read(start, start + entries * width);
    const page = new Float64Array(entries * 2);
    pages.push(page);
    for (let i = 0; i < entries; i++) {
      page[i * 2] = compressed;
      page[i * 2 + 1] = decoded;
      compressed += bytes.readUInt32LE(i * width);
      decoded += bytes.readUInt32LE(i * width + 4);
    }
  }
  if (compressed !== dataEnd || !Number.isSafeInteger(decoded)) throw new Error('Invalid Zstandard seek sizes');
  function frame(position: number) {
    let lo = 0;
    let hi = count;
    while (lo + 1 < hi) {
      const mid = Math.floor((lo + hi) / 2);
      if (pages[mid >>> 16]![(mid % 65536) * 2 + 1]! <= position) lo = mid;
      else hi = mid;
    }
    return lo;
  }
  const offset = (i: number) => i === count ? dataEnd : pages[i >>> 16]![(i % 65536) * 2]!;
  return {
    size: decoded,
    range(start: number, end: number): FrameRange {
      const i = frame(Math.max(0, start - 1));
      return { offset: offset(i), decoded: pages[i >>> 16]![(i % 65536) * 2 + 1]!,
        limit: offset(frame(end - 1) + 1), dataEnd };
    },
  };
}

export async function* decodedRange(
  uri: string, range: FileRange, frame: FrameRange, read: WorkerFileReader, signal: AbortSignal,
): AsyncGenerator<Uint8Array> {
  async function* compressed() {
    let start = frame.offset;
    let end = frame.limit;
    while (start < frame.dataEnd) {
      for await (const bytes of read(uri, [start, end])) {
        signal.throwIfAborted();
        start += bytes.length;
        if (start > end) throw new Error('Oversized Zstandard range');
        yield Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
      }
      if (start !== end) throw new Error('Truncated Zstandard range');
      end = Math.min(start + 256 * 1024, frame.dataEnd);
    }
  }
  const file = Readable.from(compressed(), { objectMode: false, signal });
  const input = createZstdDecompress();
  pipeline(file, splitZstdFrames, input, () => undefined);
  let skip = Math.max(0, range.start - 1) - frame.decoded;
  try {
    for await (const chunk of input as AsyncIterable<Buffer>) {
      if (skip < chunk.length) yield chunk.subarray(skip);
      skip = Math.max(0, skip - chunk.length);
    }
  } finally { file.destroy(); input.destroy(); }
}
