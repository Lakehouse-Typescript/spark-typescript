/// <reference types="node" />
import type { SQLOutputValue } from 'node:sqlite';
import type { SpillPolicy } from './database.js';
type MemoryReservation = { adjust(bytes: number): void; release(): void };
type Budget = {
  readonly availableBytes: number;
  reserve(operator: string): MemoryReservation;
} | undefined;
type Fail = SpillPolicy<unknown>['error'];

import { openMergeSourceDatabase } from './merge-source-database.js';
import type {
  MergeSourceIndex, MergeSourceKey, MergeSourceRow,
} from './merge-source-index.js';

const matchChunkRows = 65_536;
const matchChunkBytes = 2 * matchChunkRows / 8 + 128;
const maxMatchStateBytes = 512 * 1024;

function isSourcePayload(
  value: unknown,
): value is Pick<MergeSourceRow, 'row' | 'values' | 'matchable'> {
  return typeof value === 'object' && value !== null &&
    'row' in value && typeof value.row === 'object' && value.row !== null &&
    !Array.isArray(value.row) && 'values' in value &&
    Array.isArray(value.values) && 'matchable' in value &&
    typeof value.matchable === 'boolean';
}

function readPatch(value: unknown, fail: Fail): string[] | undefined {
  if (value === null) {
    return;
  }
  const patch: unknown = typeof value === 'string' ? JSON.parse(value) : value;
  if (!Array.isArray(patch) ||
      !patch.every((item: unknown) => typeof item === 'string')) {
    throw fail('INTERNAL_ERROR', 'Invalid MERGE source patch');
  }
  return patch;
}

function matchState(
  budget: Budget,
  persist: (id: number, value: boolean) => void,
) {
  const memory = budget?.reserve('MERGE match state');
  const chunks = new Map<number, { changed: Uint8Array; values: Uint8Array }>();
  let bytes = 0;
  function location(id: number) {
    const row = id - 1;
    return {
      chunk: Math.floor(row / matchChunkRows),
      byte: Math.floor((row % matchChunkRows) / 8),
      mask: 1 << (row % 8),
    };
  }
  return {
    get(id: number, stored: boolean): boolean {
      const { chunk, byte, mask } = location(id);
      const state = chunks.get(chunk);
      return state && ((state.changed[byte] ?? 0) & mask) !== 0
        ? ((state.values[byte] ?? 0) & mask) !== 0
        : stored;
    },
    set(id: number, value: boolean): void {
      const { chunk, byte, mask } = location(id);
      let state = chunks.get(chunk);
      if (!state && bytes + matchChunkBytes <= maxMatchStateBytes &&
          (budget?.availableBytes ?? Infinity) >= matchChunkBytes) {
        memory?.adjust(matchChunkBytes);
        state = {
          changed: new Uint8Array(matchChunkRows / 8),
          values: new Uint8Array(matchChunkRows / 8),
        };
        chunks.set(chunk, state);
        bytes += matchChunkBytes;
      }
      if (!state) {
        persist(id, value);
        return;
      }
      const previous = state.values[byte] ?? 0;
      state.changed[byte] = (state.changed[byte] ?? 0) | mask;
      state.values[byte] = value
        ? previous | mask : previous & ~mask;
    },
    close(): void {
      chunks.clear();
      memory?.release();
    },
  };
}

function encodedKey(key: MergeSourceKey): Uint8Array {
  if (typeof key === 'string') {
    return Buffer.concat([Buffer.from('s'), Buffer.from(key, 'utf16le')]);
  }
  let prefix: string;
  switch (typeof key) {
    case 'number': prefix = 'n'; break;
    case 'bigint': prefix = 'i'; break;
    case 'boolean': prefix = 'b'; break;
    case 'symbol': prefix = 'z'; break;
    default: prefix = 'u';
  }
  return Buffer.from(prefix + (typeof key === 'symbol' ? '' : String(key)));
}

function sourceRowDecoder(
  source: NonNullable<ReturnType<typeof openMergeSourceDatabase>>,
  matches: ReturnType<typeof matchState>,
  readMemory: MemoryReservation | undefined,
  fail: Fail,
) {
  const { deserialize, statements: { setPatch } } = source;
  return (record: Record<string, SQLOutputValue>): MergeSourceRow => {
    const payload = record.payload;
    const id = record.id;
    if (!(payload instanceof Uint8Array) || typeof id !== 'number') {
      throw fail(
        'INTERNAL_ERROR', 'Invalid temporary MERGE source row',
      );
    }
    readMemory?.adjust(2 * payload.byteLength + 128);
    const decoded: unknown = deserialize(payload);
    if (!isSourcePayload(decoded)) {
      throw fail('INTERNAL_ERROR', 'Invalid MERGE source payload');
    }
    const entry: MergeSourceRow = { ...decoded, matched: false };
    let storedMatch = record.matched === 1;
    let patch = readPatch(record.patch, fail);
    Object.defineProperty(entry, 'matched', {
      enumerable: true,
      get: () => matches.get(id, storedMatch),
      set(value: boolean) {
        if (value !== matches.get(id, storedMatch)) {
          matches.set(id, value);
          storedMatch = value;
        }
      },
    });
    Object.defineProperty(entry, 'patchKeys', {
      enumerable: true,
      get: () => patch,
      set(value: string[] | undefined) {
        if (value !== patch) {
          setPatch.run(value === undefined ? null : JSON.stringify(value), id);
          patch = value;
        }
      },
    });
    return entry;
  };
}

// Integer key collisions only cause an extra exact lookup.
function integerBucket(key: MergeSourceKey): number | undefined {
  if (typeof key === 'bigint') {
    return Number(BigInt.asUintN(24, key));
  }
  if (typeof key === 'number' && Number.isSafeInteger(key)) {
    return key & 0xffffff;
  }
  return undefined;
}

function sourceKeyEncoder(
  symbols: Map<symbol, number>,
  memory: MemoryReservation | undefined,
) {
  return (key: MergeSourceKey, create: boolean): Uint8Array | undefined => {
    if (typeof key !== 'symbol') {
      return encodedKey(key);
    }
    let id = symbols.get(key);
    if (id === undefined && create) {
      memory?.adjust(96);
      id = symbols.size;
      symbols.set(key, id);
    }
    return id === undefined ? undefined : Buffer.from(`z${id}`);
  };
}

function integerKeyFilter(
  budget: Budget,
  encode: ReturnType<typeof sourceKeyEncoder>,
) {
  const filterMemory = budget?.reserve('MERGE integer keys');
  let buckets: Uint8Array | undefined;
  let disabled = false;

  function recordKey(key: MergeSourceKey, first: number): void {
    if (!first || disabled) {
      return;
    }
    const bit = integerBucket(key);
    if (bit === undefined) {
      return;
    }
    if (!buckets) {
      const available = budget?.availableBytes ?? Infinity;
      const power = Math.floor(Math.log2(available / 32));
      const bytes = Math.min(2 ** 21, 2 ** power);
      if (bytes < 65536) {
        disabled = true;
        return;
      }
      filterMemory?.adjust(bytes);
      buckets = new Uint8Array(bytes);
    }
    const index = (bit >>> 3) & (buckets.length - 1);
    buckets[index] = (buckets[index] ?? 0) | (1 << (bit & 7));
  }

  function lookup(key: MergeSourceKey): Uint8Array | undefined {
    if (buckets) {
      const bit = integerBucket(key);
      if (bit !== undefined) {
        const index = (bit >>> 3) & (buckets.length - 1);
        if (((buckets[index] ?? 0) & (1 << (bit & 7))) === 0) {
          return;
        }
      }
    }
    return encode(key, false);
  }

  return {
    recordKey, lookup,
    close() {
      buckets = undefined;
      filterMemory?.release();
    },
  };
}

export function createDiskMergeSourceIndex(
  budget: Budget,
  signal?: AbortSignal,
  fail: Fail = (_, message) => new Error(message),
): MergeSourceIndex | undefined {
  signal?.throwIfAborted();
  const cacheLimit = Math.max(4096, Math.min(
    512 * 1024, Math.floor((budget?.availableBytes ?? Infinity) / 2),
  ));
  const source = openMergeSourceDatabase(cacheLimit);
  if (!source) {
    return;
  }
  const { database, statements, serialize } = source;
  const { addKey, addRow, byKey, all, first, setMatched } = statements;
  const cacheMemory = budget?.reserve('MERGE source cache');
  const readMemory = budget?.reserve('MERGE source rows');
  const symbolMemory = budget?.reserve('MERGE source keys');
  const symbols = new Map<symbol, number>();
  const matches = matchState(
    budget, (id, value) => setMatched.run(value ? 1 : 0, id),
  );
  const decode = sourceRowDecoder(source, matches, readMemory, fail);
  let size = 0;
  let cacheBytes = 0;
  let storedBytes = 0;
  let closed = false;

  const encode = sourceKeyEncoder(symbols, symbolMemory);
  const filter = integerKeyFilter(budget, encode);

  function* readRows(
    statement: ReturnType<typeof database.prepare>,
    key?: Uint8Array,
  ): Generator<MergeSourceRow, void, unknown> {
    readMemory?.release();
    try {
      const records: Iterable<
        Record<string, SQLOutputValue>, void, unknown
      > =
        key === undefined ? statement.iterate() : statement.iterate(key);
      for (const record of records) {
        signal?.throwIfAborted();
        readMemory?.release();
        yield decode(record);
      }
    } finally {
      readMemory?.release();
    }
  }

  return {
    get size() { return size; },
    add(key, entry) {
      signal?.throwIfAborted();
      const encoded = entry.matchable
        ? encode(key, true) : null;
      if (encoded === undefined) {
        throw fail('INTERNAL_ERROR', 'Missing MERGE source key');
      }
      const payload = serialize({
        row: entry.row, values: entry.values, matchable: entry.matchable,
      });
      const writeMemory = budget?.reserve('MERGE source write');
      writeMemory?.adjust(2 * payload.byteLength + 128);
      let isFirst: number;
      try {
        isFirst = encoded === null ? 0 : Number(addKey.run(encoded).changes);
        addRow.run(
          encoded, isFirst, payload, entry.matched ? 1 : 0,
          entry.patchKeys === undefined
            ? null : JSON.stringify(entry.patchKeys),
        );
      } finally {
        writeMemory?.release();
      }
      filter.recordKey(key, isFirst);
      if (encoded === null || isFirst) {
        size += 1;
      }
      storedBytes += payload.byteLength + (encoded?.byteLength ?? 0) + 64;
      const nextCacheBytes = Math.min(storedBytes, cacheLimit);
      cacheMemory?.adjust(nextCacheBytes - cacheBytes);
      cacheBytes = nextCacheBytes;
    },
    get(key) {
      signal?.throwIfAborted();
      readMemory?.release();
      const encoded = filter.lookup(key);
      if (!encoded) {
        return;
      }
      const matches: MergeSourceRow[] = [];
      for (const record of byKey.iterate(encoded)) {
        signal?.throwIfAborted();
        matches.push(decode(record));
      }
      return matches.length ? matches : undefined;
    },
    *matches(key) {
      signal?.throwIfAborted();
      readMemory?.release();
      const encoded = filter.lookup(key);
      if (encoded !== undefined) {
        yield* readRows(byKey, encoded);
      }
    },
    rows() { return readRows(all); },
    representatives() { return readRows(first); },
    finishInput() { database.exec('COMMIT; BEGIN;'); },
    close() {
      if (closed) {
        return;
      }
      closed = true;
      try { source.close(); }
      finally {
        cacheMemory?.release();
        readMemory?.release();
        symbolMemory?.release();
        filter.close();
        matches.close();
        symbols.clear();
      }
    },
  };
}
