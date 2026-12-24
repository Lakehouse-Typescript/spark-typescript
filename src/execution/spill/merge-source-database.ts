import { findSpillRuntime } from './database.js';

export function openMergeSourceDatabase(cacheLimit: number) {
  const runtime = findSpillRuntime();
  if (!runtime) {
    return;
  }
  const { sqlite, mkdtempSync, rmSync, tmpdir, join, deserialize, serialize } =
    runtime;
  const directory = mkdtempSync(join(tmpdir(), 'iceberg-sql-merge-'));
  let opened: InstanceType<typeof sqlite.DatabaseSync> | undefined;
  try {
    const database = new sqlite.DatabaseSync(join(directory, 'source.db'));
    opened = database;
    database.exec(`
      PRAGMA journal_mode = OFF;
      PRAGMA synchronous = OFF;
      PRAGMA temp_store = FILE;
      PRAGMA cache_size = -${Math.max(4, Math.floor(cacheLimit / 1024))};
      CREATE TABLE source_keys (k BLOB PRIMARY KEY) WITHOUT ROWID;
      CREATE TABLE source_rows (
        id INTEGER PRIMARY KEY, k BLOB, first INTEGER NOT NULL,
        payload BLOB NOT NULL, matched INTEGER NOT NULL, patch TEXT
      );
      CREATE INDEX source_rows_key ON source_rows (k, id);
      BEGIN;
    `);
    const statements = {
      addKey: database.prepare(
        'INSERT OR IGNORE INTO source_keys (k) VALUES (?)',
      ),
      addRow: database.prepare(
        `INSERT INTO source_rows (k, first, payload, matched, patch)
         VALUES (?, ?, ?, ?, ?)`,
      ),
      byKey: database.prepare(
        `SELECT id, payload, matched, patch FROM source_rows
         WHERE k = ? ORDER BY id`,
      ),
      all: database.prepare(
        'SELECT id, payload, matched, patch FROM source_rows ORDER BY id',
      ),
      first: database.prepare(
        `SELECT id, payload, matched, patch FROM source_rows
         WHERE first = 1 ORDER BY id`,
      ),
      setMatched: database.prepare(
        'UPDATE source_rows SET matched = ? WHERE id = ?',
      ),
      setPatch: database.prepare(
        'UPDATE source_rows SET patch = ? WHERE id = ?',
      ),
    };
    return {
      database, statements, deserialize, serialize,
      close() {
        try {
          database.close();
        } finally {
          rmSync(directory, { recursive: true, force: true });
        }
      },
    };
  } catch (error) {
    try {
      opened?.close();
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
    throw error;
  }
}
