import { openDatabase, type SpillPolicy } from './database.js';

type HashKey = string | number | bigint;

function isRow<T>(value: unknown): value is readonly T[] {
  return Array.isArray(value);
}

function encodedKey(key: HashKey): Buffer {
  // Keep one-byte strings compact and preserve lone surrogates exactly.
  if (typeof key === 'string') {
    return /[^\x00-\xff]/.test(key)
      ? Buffer.from('u' + key, 'utf16le')
      : Buffer.from('s' + key, 'latin1');
  }
  return Buffer.from((typeof key === 'bigint' ? 'b' : 'n') + key, 'ascii');
}

// SQLite keeps TEXT, numeric and BLOB keys distinct in a column with BLOB
// affinity. Keep malformed UTF-16 in the lossless BLOB encoding.
function countedKey(key: HashKey): string | number | Buffer {
  if (typeof key === 'string' && !/[\uD800-\uDFFF]/u.test(key)) return key;
  // Small integers take less space in the existing BLOB representation.
  if (typeof key === 'number' && Number.isSafeInteger(key) && Math.abs(key) >= 1_000_000_000) return key;
  return encodedKey(key);
}

function countedKeyBytes(key: string | number | Buffer): number {
  if (typeof key === 'string') return Buffer.byteLength(key, 'utf8');
  return typeof key === 'number' ? 8 : key.byteLength;
}

export function openJoinSpill<T>(
  policy: SpillPolicy<T>, signal?: AbortSignal, keepBuild = true,
) {
  // A probe-only join can store payloads directly in key order. Outer joins
  // also need an insertion-order scan of unmatched rows.
  const schema = keepBuild ? `
    CREATE TABLE rows (id INTEGER PRIMARY KEY, k BLOB, payload BLOB NOT NULL);
    CREATE INDEX lookup ON rows(k);
  ` : `
    CREATE TABLE rows (id INTEGER, k BLOB NOT NULL, payload BLOB NOT NULL,
      PRIMARY KEY (k, id)) WITHOUT ROWID;
  `;
  const { db, checked, close, rowMemory, serialize, deserialize } =
    openDatabase(policy, 'Join', `
      ${schema}
      CREATE TABLE matched (id INTEGER PRIMARY KEY);
    `, signal);
  try {
    let nextId = 1;
    const insert = db.prepare('INSERT INTO rows(id, k, payload) VALUES (?, ?, ?)');
    const lookup = db.prepare(
      'SELECT id, payload FROM rows WHERE k = ? ORDER BY id',
    );
    const mark = db.prepare('INSERT OR IGNORE INTO matched VALUES (?)');
    const unmatched = db.prepare(`
      SELECT id, payload FROM rows
      WHERE NOT EXISTS (SELECT 1 FROM matched WHERE matched.id = rows.id)
      ORDER BY id
    `);
    let sealed = false;
    function* decode(
      records: Iterable<Record<string, unknown>, void, unknown>,
    ) {
      for (const record of records) {
        signal?.throwIfAborted();
        const { id, payload } = record;
        if (typeof id !== 'number' || !(payload instanceof Uint8Array)) {
          throw policy.error('INTERNAL_ERROR', 'Invalid join spill row');
        }
        try {
          rowMemory?.adjust(payload.byteLength + 256);
          const values: unknown = deserialize(payload);
          if (!isRow<T>(values)) {
            throw policy.error('INTERNAL_ERROR', 'Invalid join spill payload');
          }
          rowMemory?.row(values, 0);
          yield { id, row: values };
        } finally {
          rowMemory?.release();
        }
      }
    }
    return {
      add(key: HashKey | null, values: readonly T[]) {
        signal?.throwIfAborted();
        if (sealed) {
          throw policy.error('INTERNAL_ERROR', 'Join spill is sealed');
        }
        try {
          rowMemory?.row(values, 256);
          const encoded = key === null ? Buffer.alloc(0) : encodedKey(key);
          const payload = serialize(values);
          rowMemory?.adjust(payload.byteLength + encoded.byteLength);
          checked(() => insert.run(nextId++, encoded, payload));
        } finally {
          rowMemory?.release();
        }
      },
      seal(trackMatches: boolean) {
        // Reuse one SQLite transaction for all probes of this private index.
        checked(() => db.exec('COMMIT; BEGIN;'));
        sealed = true;
      },
      candidates(key: HashKey) {
        return decode(lookup.iterate(encodedKey(key)));
      },
      mark(id: number) {
        checked(() => mark.run(id));
      },
      unmatched() {
        return decode(unmatched.iterate());
      },
      close,
    };
  } catch (error) {
    close();
    throw error;
  }
}

/** Only the probe row is observable. Retain multiplicity for pair joins. */
export function openCountedJoinSpill<T>(
  policy: SpillPolicy<T>, signal?: AbortSignal,
  deduplicate = false,
): ReturnType<typeof openJoinSpill<T>> & {
  addRepeated(key: HashKey | null, row: readonly T[], count: number): void;
  count(key: HashKey): number | undefined;
} {
  const {db, checked, close, rowMemory} = openDatabase(policy, 'Join', `
    CREATE TABLE counts (k BLOB PRIMARY KEY, n INTEGER NOT NULL) WITHOUT ROWID;
  `, signal);
  try {
    const insert = db.prepare(deduplicate ? `
      INSERT OR IGNORE INTO counts VALUES (?, ?)
    ` : `
      INSERT INTO counts VALUES (?, ?)
      ON CONFLICT(k) DO UPDATE SET n = n + excluded.n
    `);
    const lookup = db.prepare('SELECT n FROM counts WHERE k = ?');
    const empty: readonly T[] = [];
    const noTracking = (): never => {
      throw policy.error('INTERNAL_ERROR', 'Counted joins cannot track build rows');
    };
    let sealed = false;
    function count(key: HashKey): number | undefined {
      const encoded = countedKey(key);
      try {
        rowMemory?.adjust(countedKeyBytes(encoded) + 256);
        const value = checked(() => lookup.get(encoded))?.n;
        if (value === undefined) return;
        if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
          throw policy.error('INTERNAL_ERROR', 'Invalid join multiplicity');
        }
        return value;
      } finally {
        rowMemory?.release();
      }
    }
    function addRepeated(key: HashKey | null, _row: readonly T[], count: number) {
      signal?.throwIfAborted();
      if (sealed) throw policy.error('INTERNAL_ERROR', 'Join spill is sealed');
      if (!Number.isSafeInteger(count) || count < 1) throw new RangeError('Invalid join multiplicity');
      if (key === null) return;
      const encoded = countedKey(key);
      try {
        rowMemory?.adjust(countedKeyBytes(encoded) + 256);
        checked(() => insert.run(encoded, deduplicate ? 1 : count));
      } finally {
        rowMemory?.release();
      }
    }
    return {
      add(key) { addRepeated(key, [], 1); },
      addRepeated,
      count,
      seal(trackMatches) {
        if (trackMatches) noTracking();
        checked(() => db.exec('COMMIT; BEGIN;'));
        sealed = true;
      },
      *candidates(key) {
        const copies = count(key) ?? 0;
        for (let id = 1; id <= copies; id++) {
          signal?.throwIfAborted();
          yield {id, row: empty};
        }
      },
      mark: noTracking,
      unmatched: noTracking,
      close,
    };
  } catch (error) {
    close();
    throw error;
  }
}
