import { openDatabase, type SpillPolicy } from './database.js';

export interface SortSpillRow<T> {
  readonly row: readonly T[];
  readonly keys: readonly T[];
  readonly position: number;
}

function isSortSpillRow<T>(value: unknown): value is SortSpillRow<T> {
  return typeof value === 'object' && value !== null &&
    'row' in value && Array.isArray(value.row) &&
    'keys' in value && Array.isArray(value.keys) &&
    'position' in value && Number.isSafeInteger(value.position);
}

export function openSortSpill<T>(policy: SpillPolicy<T>, signal?: AbortSignal) {
  const { db, checked, close, serialize, deserialize } =
    openDatabase(policy, 'Sort', `
      CREATE TABLE rows (
        run INTEGER NOT NULL, position INTEGER NOT NULL, payload BLOB NOT NULL,
        PRIMARY KEY (run, position)
      ) WITHOUT ROWID;
    `, signal);
  try {
    const insert = db.prepare('INSERT INTO rows VALUES (?, ?, ?)');
    const remove = db.prepare('DELETE FROM rows WHERE run = ?');
    let nextRun = 0;
    return {
      startRun() {
        return nextRun++;
      },
      add(run: number, position: number, row: SortSpillRow<T>) {
        signal?.throwIfAborted();
        const payload = serialize(row);
        checked(() => insert.run(run, position, payload));
      },
      *rows(run: number): Generator<SortSpillRow<T>, void, unknown> {
        const read = db.prepare(
          'SELECT payload FROM rows WHERE run = ? ORDER BY position',
        );
        for (const record of read.iterate(run)) {
          signal?.throwIfAborted();
          if (!(record.payload instanceof Uint8Array)) {
            throw policy.error('INTERNAL_ERROR', 'Invalid sort spill payload');
          }
          const row: unknown = deserialize(record.payload);
          if (!isSortSpillRow<T>(row)) {
            throw policy.error('INTERNAL_ERROR', 'Invalid sort spill row');
          }
          yield row;
        }
      },
      removeRun(run: number) {
        checked(() => remove.run(run));
      },
      close,
    };
  } catch (error) {
    close();
    throw error;
  }
}
