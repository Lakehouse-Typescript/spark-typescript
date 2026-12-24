import { decodedRange } from './seekable-zstd.js';
import { createReadStream } from 'node:fs';
import { glob, open, readdir, realpath, stat } from 'node:fs/promises';
import type { Stats } from 'node:fs';
import { basename, extname, isAbsolute, join, resolve, sep } from 'node:path';
import { pipeline, Readable } from 'node:stream';
import type { Transform } from 'node:stream';
import { createGunzip, createInflate, createZstdDecompress } from 'node:zlib';
import { invalidArgument, SparkError } from './errors.js';
import { flatMapRows, rowsOf, RowStream } from './rows.js';
import { LineSplitter } from './text-lines.js';
import { splitZstdFrames } from './zstd-frames.js';

const decompressors: Readonly<Record<string, () => Transform>> = {
  '.gz': createGunzip,
  '.deflate': createInflate,
  '.zst': createZstdDecompress,
};
const unsupportedCompression = new Set(['.bz2', '.lz4', '.snappy']);

/** Returns the decompressor for a file, or `undefined` for uncompressed text. */
function decompressorFor(path: string): (() => Transform) | undefined {
  const extension = extname(path).toLowerCase();
  if (unsupportedCompression.has(extension)) {
    throw new SparkError('UNSUPPORTED_OPERATION',
      `Cannot read ${path}. Compressed text must use .gz, .deflate or .zst`);
  }
  return decompressors[extension];
}

function isZstd(path: string): boolean {
  return extname(path).toLowerCase() === '.zst';
}

export function validateInputPath(path: string): void {
  if (path.trim().length === 0) throw invalidArgument('Input path must not be empty');
}

export interface InputPaths {
  readonly literal: string;
  readonly patterns: readonly string[];
}

export function resolveInputPaths(path: string): InputPaths {
  const parts: string[] = [];
  let start = 0;
  let braces = 0;
  for (let index = 0; index < path.length; index += 1) {
    const character = path[index];
    if (character === '{') braces += 1;
    else if (character === '}' && braces > 0) braces -= 1;
    else if (character === ',' && braces === 0) {
      parts.push(path.slice(start, index).trim());
      start = index + 1;
    }
  }
  parts.push(path.slice(start).trim());
  const literal = parts.length === 1 ? resolve(path)
    : isAbsolute(path) ? path : `${process.cwd()}${sep}${path}`;
  return { literal, patterns: parts.map((part) => part === '' ? '' : resolve(part)) };
}

export async function listInputFiles(paths: InputPaths): Promise<string[]> {
  const literal = await inputStat(paths.literal);
  if (literal !== undefined) return listSingleInput(resolve(paths.literal), literal);

  const files: string[] = [];
  for (const pattern of paths.patterns) {
    if (pattern === '') throw invalidArgument('Input paths must not be empty');
    const metadata = await inputStat(pattern);
    if (metadata !== undefined) {
      for (const file of await listSingleInput(pattern, metadata)) files.push(file);
      continue;
    }
    if (!/[*?\[\]{}]/u.test(pattern)) {
      await stat(pattern);
      continue;
    }
    const matches: string[] = [];
    for await (const match of globVisible(pattern)) matches.push(match);
    if (matches.length === 0) {
      await stat(pattern);
      continue;
    }
    const expanded = new Set<string>();
    for (const match of matches.sort()) {
      const target = await stat(match);
      if (!target.isFile() && !target.isDirectory()) continue;
      for (const file of await listSingleInput(match, target)) expanded.add(file);
    }
    for (const file of [...expanded].sort()) files.push(file);
  }
  return files;
}

/**
 * Finds the paths of a pattern. Wildcards skip hidden names, but a name that
 * the pattern spells out is wanted. After "**" or a group in braces, which can
 * cover several levels, such a name may occur at any depth.
 */
async function* globVisible(pattern: string): AsyncGenerator<string, void, unknown> {
  const parts = pattern.split(sep);
  const variable = parts.findIndex((part) => part.includes('**') || part.includes('{'));
  const fixed = variable < 0 ? parts : parts.slice(0, variable);
  const later = new Set(parts.slice(fixed.length).flatMap((part) => part.split(/[{},]/u)));
  const spelledOut = new Set([...fixed, ...later]);
  // Node.js passes only the name of some entries, so this just skips directories early.
  const exclude = (path: string): boolean =>
    isHidden(basename(path)) && !spelledOut.has(basename(path));
  for await (const match of glob(pattern, { exclude })) {
    const path = resolve(match);
    const visible = path.split(sep).every((name, depth) => !isHidden(name) ||
      (depth < fixed.length ? fixed[depth] === name : later.has(name)));
    if (visible) yield path;
  }
}

function isHidden(name: string): boolean {
  return name.startsWith('.') || name.startsWith('_');
}

async function inputStat(path: string): Promise<Stats | undefined> {
  try {
    return await stat(path);
  } catch (error) {
    if (error !== null && typeof error === 'object' && 'code' in error &&
      (error.code === 'ENOENT' || error.code === 'ENOTDIR' || error.code === 'ENAMETOOLONG')) {
      return undefined;
    }
    throw error;
  }
}

async function listSingleInput(path: string, metadata: Stats): Promise<string[]> {
  if (metadata.isFile()) return [path];
  if (!metadata.isDirectory()) {
    throw invalidArgument(`Input path ${path} is not a file or directory`);
  }
  const files: string[] = [];
  const visit = async (directory: string, ancestors: ReadonlySet<string>): Promise<void> => {
    const actual = await realpath(directory);
    if (ancestors.has(actual)) return;
    const nextAncestors = new Set(ancestors).add(actual);
    const entries = await readdir(directory, { withFileTypes: true });
    entries.sort((left, right) => left.name < right.name ? -1 : left.name > right.name ? 1 : 0);
    for (const entry of entries) {
      if (isHidden(entry.name)) continue;
      const child = join(directory, entry.name);
      const target = entry.isSymbolicLink() ? await stat(child) : entry;
      if (target.isDirectory()) await visit(child, nextAncestors);
      else if (target.isFile()) files.push(child);
    }
  };
  await visit(path, new Set());
  return files;
}

export interface TextFileSplit {
  readonly path: string;
  readonly start: number;
  readonly end: number;
}

interface FileRange extends TextFileSplit {
  readonly compressed: boolean;
}

export async function buildTextFilePartitions(
  source: InputPaths | string[],
  numPartitions: number,
  signal: AbortSignal,
): Promise<TextFileSplit[][]> {
  const paths = Array.isArray(source) ? source : await listInputFiles(source);
  const files: FileRange[] = [];
  let totalBytes = 0;
  for (const path of paths) {
    signal.throwIfAborted();
    const { size } = await stat(path);
    if (!Number.isSafeInteger(size) || !Number.isSafeInteger(totalBytes + size)) {
      throw invalidArgument('textFile() input is larger than the local runtime can partition');
    }
    files.push({
      path, start: totalBytes, end: totalBytes + size,
      compressed: decompressorFor(path) !== undefined,
    });
    totalBytes += size;
  }

  const partitions = Array.from({ length: numPartitions }, () => [] as TextFileSplit[]);
  if (totalBytes === 0) return partitions;

  const boundaries = [0];
  for (let index = 1; index < numPartitions; index += 1) {
    signal.throwIfAborted();
    const target = Number(
      BigInt(totalBytes) * BigInt(index) / BigInt(numPartitions),
    );
    const file = files.find(({ start, end }) => start <= target && target < end);
    const boundary = file === undefined || target === file.start
      ? target
      // Reading cannot start in the middle of a compressed file.
      : file.compressed ? file.end : file.start + await nextLineBoundary(
        file.path,
        target - file.start,
        file.end - file.start,
        signal,
      );
    boundaries.push(Math.max(boundaries.at(-1) ?? 0, Math.min(totalBytes, boundary)));
  }
  boundaries.push(totalBytes);

  for (let partition = 0; partition < numPartitions; partition += 1) {
    const globalStart = boundaries[partition] ?? 0;
    const globalEnd = boundaries[partition + 1] ?? globalStart;
    for (const file of files) {
      const start = Math.max(globalStart, file.start) - file.start;
      const end = Math.min(globalEnd, file.end) - file.start;
      if (start < end) partitions[partition]!.push({ path: file.path, start, end });
    }
  }
  return partitions;
}

async function nextLineBoundary(
  path: string,
  target: number,
  size: number,
  signal: AbortSignal,
): Promise<number> {
  if (target <= 0 || target >= size) return Math.min(target, size);
  const file = await open(path, 'r');
  try {
    const previous = Buffer.alloc(1);
    await file.read(previous, 0, 1, target - 1);
    if (previous[0] === 0x0a) return target;
    if (previous[0] === 0x0d) {
      const current = Buffer.alloc(1);
      const { bytesRead } = await file.read(current, 0, 1, target);
      return target + (bytesRead > 0 && current[0] === 0x0a ? 1 : 0);
    }

    const buffer = Buffer.alloc(64 * 1024);
    let position = target;
    while (position < size) {
      signal.throwIfAborted();
      const { bytesRead } = await file.read(
        buffer,
        0,
        Math.min(buffer.length, size - position),
        position,
      );
      if (bytesRead === 0) return size;
      for (let index = 0; index < bytesRead; index += 1) {
        const byte = buffer[index];
        if (byte === 0x0a) return position + index + 1;
        if (byte === 0x0d) {
          const afterCarriageReturn = position + index + 1;
          if (afterCarriageReturn >= size) return afterCarriageReturn;
          const next = index + 1 < bytesRead
            ? buffer[index + 1]
            : await readByte(file, afterCarriageReturn);
          return afterCarriageReturn + (next === 0x0a ? 1 : 0);
        }
      }
      position += bytesRead;
    }
    return size;
  } finally {
    await file.close();
  }
}

async function readByte(
  file: Awaited<ReturnType<typeof open>>,
  position: number,
): Promise<number | undefined> {
  const byte = Buffer.alloc(1);
  const { bytesRead } = await file.read(byte, 0, 1, position);
  return bytesRead === 0 ? undefined : byte[0];
}

/** Reads the lines of one split. */
export function readTextSplit(split: TextFileSplit, signal: AbortSignal): RowStream<string> {
  return new RowStream(flatMapRows(rowsOf(readLines(split, signal)), (lines) => lines, signal));
}

async function* readLines(
  split: TextFileSplit,
  signal: AbortSignal,
): AsyncGenerator<string[], void, unknown> {
  const lines = new LineSplitter();
  let atFileStart = split.start === 0;
  for await (const text of readText(split.path, signal, split)) {
    yield lines.push(atFileStart && text.startsWith('\uFEFF') ? text.slice(1) : text);
    atFileStart = false;
  }
  yield lines.finish();
}

/** Reads a whole file as text. */
export async function readTextFile(path: string, signal: AbortSignal): Promise<string> {
  const chunks: string[] = [];
  for await (const text of readText(path, signal)) chunks.push(text);
  return chunks.join('');
}

export type WorkerFileReader = (uri: string, range?: readonly [number, number]) => AsyncIterable<Uint8Array>;

export async function* readWorkerFiles(
  uris: readonly string[], format: 'lines' | 'whole' | 'binary' | 'decoded',
  read: WorkerFileReader, signal: AbortSignal, range?: import('./file-system.js').FileRange,
): AsyncGenerator<unknown> {
  for (const uri of uris) {
    signal.throwIfAborted();
    if (format === 'binary') {
      const chunks: Uint8Array[] = [];
      for await (const chunk of read(uri)) chunks.push(chunk);
      yield [uri, Buffer.concat(chunks)];
      continue;
    }
    const decoder = range?.frame ? undefined : decompressorFor(uri)?.();
    const file = Readable.from(range ? splitBytes(uri, range, read, signal) : read(uri), { objectMode: false, signal });
    const text = decodeText(uri, signal, file, decoder);
    if (format === 'decoded') {
      yield* text;
    } else if (format === 'whole') {
      const chunks: string[] = [];
      for await (const chunk of text) chunks.push(chunk);
      yield [uri, chunks.join('')];
    } else {
      const lines = new LineSplitter();
      let first = !range || range.start === 0;
      for await (const chunk of text) {
        yield* lines.push(first && chunk.startsWith('\uFEFF') ? chunk.slice(1) : chunk);
        first = false;
      }
      yield* lines.finish();
    }
  }
}

async function* readText(
  path: string,
  signal: AbortSignal,
  range?: { readonly start: number; readonly end: number },
): AsyncGenerator<string, void, unknown> {
  signal.throwIfAborted();
  const decompressor = decompressorFor(path)?.();
  const file = createReadStream(path, decompressor !== undefined || range === undefined
    ? { signal }
    : { start: range.start, end: range.end - 1, signal });
  yield* decodeText(path, signal, file, decompressor);
}

async function* decodeText(path: string, signal: AbortSignal, file: Readable, decompressor?: Transform) {
  const input: Readable = decompressor ?? file;
  // Errors reach the reader through the last stream.
  if (decompressor !== undefined) {
    if (isZstd(path)) pipeline(file, splitZstdFrames, decompressor, () => undefined);
    else pipeline(file, decompressor, () => undefined);
  }
  input.setEncoding('utf8');
  try {
    for await (const text of input as AsyncIterable<string>) {
      signal.throwIfAborted();
      yield text;
    }
  } catch (error) {
    signal.throwIfAborted();
    if (error instanceof Error && 'code' in error && /^(Z_|ZSTD_)/u.test(String(error.code))) {
      throw new SparkError('TASK_FAILED', `Cannot decompress ${path}: ${error.message}`, { cause: error });
    }
    throw error;
  } finally {
    file.destroy();
    input.destroy();
  }
}

// A split owns each line whose first byte falls in [start, end). Scan raw
// delimiters before decoding, so a split can begin inside a UTF-8 sequence.
async function* splitBytes(
  uri: string, range: import('./file-system.js').FileRange,
  read: WorkerFileReader, signal: AbortSignal,
): AsyncGenerator<Uint8Array> {
  const { start, end, size, frame } = range;
  let position = Math.max(0, start - 1);
  let previous = -1;
  let owned = start === 0;
  while (position < size) {
    // Read a small overlap for ordinary lines, then extend only long records.
    const limit = frame ? size : Math.min(size, position < end
      ? end + Math.min(4096, end - start)
      : position + 256 * 1024);
    const chunks = frame ? decodedRange(uri, range, frame, read, signal) : read(uri, [position, limit]);
    for await (const chunk of chunks) {
      signal.throwIfAborted();
      if (chunk.length > limit - position) throw new Error('Oversized storage range');
      let begin = owned ? 0 : -1;
      for (let i = 0; i < chunk.length; i++, position++) {
        const byte = chunk[i]!;
        if (!owned && position >= start) {
          if (position >= end) return;
          if (previous === 10 || (previous === 13 && byte !== 10)) {
            owned = true;
            begin = i;
          }
        }
        previous = byte;
        if (owned && position + 1 >= end && (byte === 10 || byte === 13)) {
          yield chunk.subarray(begin, i + 1);
          return;
        }
      }
      if (begin >= 0) yield chunk.subarray(begin);
    }
    if (position !== limit) throw new Error('Truncated storage range');
  }
}
