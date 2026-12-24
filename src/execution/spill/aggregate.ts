import { openDatabase, type SpillPolicy } from './database.js';

function isSpillPayload<T>(value: unknown): value is Omit<SpillRow<T>, 'key'> {
  return typeof value === 'object' && value !== null &&
    'row' in value && Array.isArray(value.row) &&
    (!('values' in value) || value.values === undefined ||
      Array.isArray(value.values)) &&
    (!('level' in value) || value.level === undefined ||
      typeof value.level === 'number') &&
    (!('states' in value) || value.states === undefined ||
      (Array.isArray(value.states) && value.states.every(
        (state: unknown) => typeof state === 'object' && state !== null,
      )));
}

export interface SpillRow<T> {
  readonly key: string;
  readonly row: readonly T[];
  readonly values?: readonly T[];
  readonly level?: number;
  readonly states?: readonly object[];
}

export function openAggregateSpill<T>(policy: SpillPolicy<T>, signal?: AbortSignal) {
  const { db, checked, close, rowMemory, serialize, deserialize } =
    openDatabase(policy, 'Aggregate', `
      CREATE TABLE rows (
        k BLOB NOT NULL, seq INTEGER NOT NULL, payload BLOB NOT NULL,
        PRIMARY KEY (k, seq)
      ) WITHOUT ROWID;
    `, signal);
  try {
    const insert = db.prepare('INSERT INTO rows VALUES (?, ?, ?)');
    const read = db.prepare('SELECT k, payload FROM rows ORDER BY k, seq');
    let sequence = 0;
    let finished = false;
    return {
      add(
        key: string, row: readonly T[], values?: readonly T[], level?: number,
        states?: readonly object[],
      ) {
        signal?.throwIfAborted();
        if (finished) {
          throw policy.error('INTERNAL_ERROR', 'Aggregate spill is sealed');
        }
        try {
          rowMemory?.row(row, 256 + 2 * key.length);
          if (values) {
            rowMemory?.row(values, 0);
          }
          const payload = serialize({ row, values, level, states });
          rowMemory?.adjust(payload.byteLength);
          checked(() =>
            insert.run(Buffer.from(key, 'utf16le'), sequence++, payload),
          );
        } finally {
          rowMemory?.release();
        }
      },
      finish() {
        checked(() => db.exec('COMMIT'));
        finished = true;
      },
      *rows(): Generator<SpillRow<T>, void, unknown> {
        if (!finished) {
          throw policy.error('INTERNAL_ERROR', 'Aggregate spill is not sealed');
        }
        try {
          for (const record of read.iterate()) {
            signal?.throwIfAborted();
            rowMemory?.release();
            const { k, payload } = record;
            if (!(k instanceof Uint8Array) ||
                !(payload instanceof Uint8Array)) {
              throw policy.error(
                'INTERNAL_ERROR', 'Invalid aggregate spill row',
              );
            }
            rowMemory?.adjust(k.byteLength + payload.byteLength + 256);
            const entry: unknown = deserialize(payload);
            if (!isSpillPayload<T>(entry)) {
              throw policy.error('INTERNAL_ERROR', 'Invalid aggregate payload');
            }
            rowMemory?.row(entry.row, 0);
            if (entry.values) {
              rowMemory?.row(entry.values, 0);
            }
            const key = Buffer.from(k.buffer, k.byteOffset, k.byteLength)
              .toString('utf16le');
            yield { ...entry, key };
          }
        } finally {
          rowMemory?.release();
        }
      },
      close,
    };
  } catch (error) {
    close();
    throw error;
  }
}
