import type { WorkingMemory } from '../memory.js';

type Operator = 'Aggregate' | 'Sort' | 'Join';
type SpillLimit = `max${Operator}SpillBytes`;

export interface SpillPolicy<T> {
  workingMemory(signal?: AbortSignal): WorkingMemory<T> | undefined;
  limit(operator: Operator, signal?: AbortSignal): number | undefined;
  error(code: 'INTERNAL_ERROR' | 'UNSUPPORTED_FEATURE', message: string): Error;
  exceeded(name: SpillLimit, limit: number, actual: number, message: string, operator: Operator): Error;
}

const spillPageBytes = 4096;
const spillCacheBytes = 256 * 1024;

function hasFunctions(
  value: unknown, names: readonly string[],
): value is object {
  return typeof value === 'object' && value !== null && names.every((name) => {
    const member: unknown = Reflect.get(value, name);
    return typeof member === 'function';
  });
}

function isSqlite(value: unknown): value is Pick<
  typeof import('node:sqlite'), 'DatabaseSync'
> {
  return hasFunctions(value, ['DatabaseSync']);
}

function isFileSystem(value: unknown): value is Pick<
  typeof import('node:fs'), 'mkdtempSync' | 'rmSync'
> {
  return hasFunctions(value, ['mkdtempSync', 'rmSync']);
}

function isOs(
  value: unknown,
): value is Pick<typeof import('node:os'), 'tmpdir'> {
  return hasFunctions(value, ['tmpdir']);
}

function isPath(
  value: unknown,
): value is Pick<typeof import('node:path'), 'join'> {
  return hasFunctions(value, ['join']);
}

function isV8(value: unknown): value is Pick<
  typeof import('node:v8'), 'serialize' | 'deserialize'
> {
  return hasFunctions(value, ['serialize', 'deserialize']);
}

export function findSpillRuntime() {
  if (typeof process === 'undefined' || !process.versions?.node ||
      process.versions.bun || !process.getBuiltinModule) {
    return;
  }
  const builtin = process.getBuiltinModule.bind(process);
  const sqlite = builtin('node:sqlite');
  const fs = builtin('node:fs');
  const os = builtin('node:os');
  const path = builtin('node:path');
  const v8 = builtin('node:v8');
  if (!isSqlite(sqlite) || !isFileSystem(fs) || !isOs(os) ||
      !isPath(path) || !isV8(v8)) {
    return;
  }
  const { mkdtempSync, rmSync } = fs;
  const { tmpdir } = os;
  const { join } = path;
  const { serialize, deserialize } = v8;
  return { sqlite, mkdtempSync, rmSync, tmpdir, join, serialize, deserialize };
}

export function openDatabase<T>(
  policy: SpillPolicy<T>,
  operator: Operator,
  schema: string,
  signal?: AbortSignal,
) {
  const limit = policy.limit(operator, signal);
  if (limit === undefined) {
    throw policy.error('INTERNAL_ERROR', `${operator} spill is not enabled`);
  }
  if (!Number.isSafeInteger(limit) || limit < 2 * spillPageBytes ||
      limit > 4_294_967_294 * spillPageBytes) {
    throw new RangeError('Invalid spill byte limit');
  }
  signal?.throwIfAborted();
  const runtime = findSpillRuntime();
  if (!runtime) {
    throw policy.error('UNSUPPORTED_FEATURE', `${operator} spill requires Node.js SQLite`);
  }
  const { sqlite, mkdtempSync, rmSync, tmpdir, join, serialize, deserialize } = runtime;
  const budget = policy.workingMemory(signal);
  const cache = budget?.reserve(`${operator} spill cache`);
  const rowMemory = budget?.reserve(`${operator} spill row`);
  const cacheBytes = Math.max(spillPageBytes, Math.min(
    spillCacheBytes, Math.floor((budget?.availableBytes ?? Infinity) / 8),
  ));
  let directory: string | undefined;
  let database: InstanceType<typeof sqlite.DatabaseSync> | undefined;
  let closed = false;
  function close() {
    if (closed) return;
    closed = true;
    try {
      database?.close();
    } finally {
      try {
        if (directory) rmSync(directory, { recursive: true, force: true });
      } finally {
        rowMemory?.release();
        cache?.release();
      }
    }
  }
  const checked = <R>(work: () => R): R => {
    signal?.throwIfAborted();
    try {
      return work();
    } catch (error) {
      if (typeof error === 'object' && error !== null &&
          'errcode' in error && error.errcode === 13) {
        throw policy.exceeded(
          `max${operator}SpillBytes`, limit, limit + 1,
          `${operator} spill exceeds ${limit} bytes`, operator,
        );
      }
      throw error;
    }
  };
  try {
    cache?.adjust(cacheBytes);
    directory = mkdtempSync(join(tmpdir(), `sql-${operator.toLowerCase()}-`));
    database = new sqlite.DatabaseSync(join(directory, 'spill.db'));
    const db = database;
    checked(() => db.exec(`
      PRAGMA page_size = ${spillPageBytes};
      PRAGMA journal_mode = OFF;
      PRAGMA synchronous = OFF;
      PRAGMA temp_store = FILE;
      PRAGMA cache_size = -${Math.ceil(cacheBytes / 1024)};
      PRAGMA max_page_count = ${Math.floor(limit / spillPageBytes)};
      ${schema}
      BEGIN;
    `));
    return { db, checked, close, rowMemory, serialize, deserialize };
  } catch (error) {
    close();
    throw error;
  }
}
