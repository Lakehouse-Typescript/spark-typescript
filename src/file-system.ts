import { createReadStream, createWriteStream } from 'node:fs';
import { readdir, rm, stat } from 'node:fs/promises';
import { extname, join } from 'node:path';
import { pipeline } from 'node:stream/promises';
import { fileURLToPath } from 'node:url';
import { invalidArgument } from './errors.js';
import type { EvaluationContext } from './execution.js';
import { createOwnedTemporaryDirectory } from './temp-directory.js';

/** An attempt selected for publication under its final partition name. */
export interface StagedPart {
  readonly name: string;
  readonly stagedPath: string;
}

export interface FileRange {
  readonly frame?: import('./seekable-zstd.js').FrameRange;
  readonly start: number;
  readonly end: number;
  readonly size: number;
}

export interface OutputMarker {
  readonly name: '_SUCCESS';
  readonly bytes: Uint8Array;
}

/** A filesystem bound to one URI authority. Paths start with /. */
export interface SparkFileSystem {
  openStage?(path: string, signal: AbortSignal): Promise<StageWriter>;
  stagePart?(path: string, file: SparkOutputFile, signal: AbortSignal): Promise<void>;
  commitParts?(path: string, parts: readonly StagedPart[], signal: AbortSignal, marker: string): Promise<void>;
  discardParts?(path: string): Promise<void>;
  size?(path: string, signal: AbortSignal): Promise<number>;
  readRange?(path: string, start: number, end: number, signal: AbortSignal): AsyncIterable<Uint8Array>;
  /** Parquet scans also visit partition directories such as _region=east. */
  list(
    path: string, signal: AbortSignal, options?: { readonly includePartitionDirectories?: boolean },
  ): Promise<string[]>;
  read(path: string, signal: AbortSignal): AsyncIterable<Uint8Array>;
  publish(path: string, files: readonly SparkOutputFile[], signal: AbortSignal): Promise<void>;
}

/** Hidden files remain hidden even when their names look like partition keys. */
export function visibleInputName(name: string, partitionDirectory = false): boolean {
  return !/^[._]/.test(name) || (partitionDirectory && name.startsWith('_') && name.includes('='));
}

export function visibleInputPath(relative: string, includePartitionDirectories = false): boolean {
  return relative.split('/').every((name, index, parts) =>
    visibleInputName(name, includePartitionDirectories && index < parts.length - 1));
}

export interface StageWriter {
  write(bytes: Uint8Array): Promise<void>;
  finish(): Promise<void>;
  abort(): Promise<void>;
}

export interface SparkOutputFile {
  readonly name: string;
  readonly size: number;
  readonly open: () => ReturnType<typeof createReadStream>;
}

export interface RemotePath {
  readonly fs: SparkFileSystem;
  readonly root: string;
  readonly path: string;
}

export function parseLocation(value: string) {
  const match = /^([a-z][a-z0-9+.-]*):\/\/([^/]*)(.*)$/i.exec(value);
  if (!match) {
    if (/^(?:s3a?|hdfs):/i.test(value)) throw invalidArgument('Expected a storage URI with an authority');
    return { local: value };
  }
  const scheme = match[1]!.toLowerCase();
  if (scheme === 'file') return { local: fileURLToPath(value) };
  const authority = match[2]!;
  if (!authority || /[?#@\s\\]/.test(authority)) throw invalidArgument('Invalid filesystem authority');
  const path = match[3]!.replace(/\/+$/, '') || '/';
  if (/[\\\0]/.test(path) || path.includes('//') || path.split('/').some(p => p === '.' || p === '..')) {
    throw invalidArgument('Use an absolute filesystem path without traversal components');
  }
  const root = scheme + '://' + authority;
  return { root, path, key: (scheme === 's3a' ? 's3' : scheme) + '://' + authority };
}

export async function stageInputs(
  remote: RemotePath, evaluation: EvaluationContext, base: string | undefined,
): Promise<{ file: string; uri: string }[]> {
  const signal = evaluation.signal;
  const paths = await remote.fs.list(remote.path, signal);
  const directory = await createOwnedTemporaryDirectory(base, 'spark-input-');
  const cleanup = () => rm(directory, { recursive: true, force: true });
  evaluation.registerCleanup(directory, cleanup);
  try {
    signal.throwIfAborted();
    const files = [];
    for (const path of paths.sort()) {
      signal.throwIfAborted();
      const suffix = extname(path);
      const file = join(directory, String(files.length) + (/^\.[a-z0-9]{1,16}$/i.test(suffix) ? suffix : ''));
      await pipeline(remote.fs.read(path, signal), createWriteStream(file, { flags: 'wx', mode: 0o600 }), { signal });
      files.push({ file, uri: remote.root + path });
    }
    return files;
  } catch (error) {
    await cleanup();
    throw error;
  }
}

export async function publishDirectory(remote: RemotePath, directory: string, signal: AbortSignal): Promise<void> {
  if (remote.path === '/') throw invalidArgument('Output requires a directory below the filesystem root');
  const files: SparkOutputFile[] = [];
  for (const name of (await readdir(directory)).sort()) {
    if (!/^part-\d+$/.test(name)) continue;
    const file = join(directory, name);
    files.push({ name, size: (await stat(file)).size, open: () => createReadStream(file) });
  }
  const success = join(directory, '_SUCCESS');
  const marker = await stat(success);
  files.push({ name: '_SUCCESS', size: marker.size, open: () => createReadStream(success) });
  signal.throwIfAborted();
  await remote.fs.publish(remote.path, files, signal);
}
