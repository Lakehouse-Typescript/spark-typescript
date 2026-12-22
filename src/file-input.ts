import { createReadStream } from 'node:fs';
import { glob, open, readdir, realpath, stat } from 'node:fs/promises';
import type { Stats } from 'node:fs';
import { basename, isAbsolute, join, resolve, sep } from 'node:path';
import { createInterface } from 'node:readline';
import { invalidArgument } from './errors.js';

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
    for await (const match of glob(pattern, {
      exclude: (entry) => {
        const name = basename(entry);
        return name.startsWith('.') || name.startsWith('_');
      },
    })) matches.push(resolve(match));
    if (matches.length === 0) {
      await stat(pattern);
      continue;
    }
    const expanded = new Set<string>();
    for (const match of matches.sort()) {
      const name = basename(match);
      if (name.startsWith('.') || name.startsWith('_')) continue;
      const target = await stat(match);
      if (!target.isFile() && !target.isDirectory()) continue;
      for (const file of await listSingleInput(match, target)) expanded.add(file);
    }
    for (const file of [...expanded].sort()) files.push(file);
  }
  return files;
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
      if (entry.name.startsWith('.') || entry.name.startsWith('_')) continue;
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

interface FileRange {
  readonly path: string;
  readonly start: number;
  readonly end: number;
}

export async function buildTextFilePartitions(
  source: InputPaths,
  numPartitions: number,
  signal: AbortSignal,
): Promise<TextFileSplit[][]> {
  const paths = await listInputFiles(source);
  const files: FileRange[] = [];
  let totalBytes = 0;
  for (const path of paths) {
    signal.throwIfAborted();
    const { size } = await stat(path);
    if (!Number.isSafeInteger(size) || !Number.isSafeInteger(totalBytes + size)) {
      throw invalidArgument('textFile() input is larger than the local runtime can partition');
    }
    files.push({ path, start: totalBytes, end: totalBytes + size });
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
      : file.start + await nextLineBoundary(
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

export async function* readTextSplit(
  split: TextFileSplit,
  signal: AbortSignal,
): AsyncGenerator<string, void, unknown> {
  signal.throwIfAborted();
  const stream = createReadStream(split.path, {
    start: split.start,
    end: split.end - 1,
    signal,
  });
  const lines = createInterface({ input: stream, crlfDelay: Infinity });
  try {
    for await (const line of lines) {
      signal.throwIfAborted();
      yield line;
    }
  } finally {
    lines.close();
    stream.destroy();
  }
}
