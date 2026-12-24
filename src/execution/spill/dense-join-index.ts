import type { JoinBucket, JoinKey } from '../hash-join.js';

/** A gap starts the ordinary hash table. This keeps spill iteration in build
 * order and prevents sparse keys from allocating holes. */
export class DenseJoinIndex<T> implements ReadonlyMap<JoinKey, JoinBucket<T>> {
  readonly #dense: JoinBucket<T>[] = [];
  readonly #tail = new Map<JoinKey, JoinBucket<T>>();
  #base = 0;

  get size() { return this.#dense.length + this.#tail.size; }

  appends(key: JoinKey | null) {
    return typeof key === 'number' && Number.isSafeInteger(key) &&
      !this.#tail.size && (!this.#dense.length || key - this.#base === this.#dense.length);
  }

  get(key: JoinKey) {
    if (typeof key === 'number' && Number.isSafeInteger(key)) {
      const offset = key - this.#base;
      if (offset >= 0 && offset < this.#dense.length) return this.#dense[offset];
    }
    return this.#tail.get(key);
  }

  has(key: JoinKey) { return this.get(key) !== undefined; }

  set(key: JoinKey, value: JoinBucket<T>) {
    if (typeof key === 'number' && Number.isSafeInteger(key)) {
      if (!this.size) this.#base = key === 0 ? 0 : key;
      const offset = key - this.#base;
      if (offset >= 0 && (offset < this.#dense.length ||
          (!this.#tail.size && offset === this.#dense.length))) {
        this.#dense[offset] = value;
        return;
      }
    }
    this.#tail.set(key, value);
  }

  clear() {
    this.#dense.length = 0;
    this.#tail.clear();
  }

  *keys(): Generator<JoinKey, undefined> {
    for (let i = 0; i < this.#dense.length; i++) yield this.#base + i;
    yield* this.#tail.keys();
  }

  *values(): Generator<JoinBucket<T>, undefined> {
    yield* this.#dense;
    yield* this.#tail.values();
  }

  *entries(): Generator<[JoinKey, JoinBucket<T>], undefined> {
    for (let i = 0; i < this.#dense.length; i++) yield [this.#base + i, this.#dense[i]!];
    yield* this.#tail;
  }

  [Symbol.iterator]() { return this.entries(); }

  forEach(fn: (value: JoinBucket<T>, key: JoinKey, map: ReadonlyMap<JoinKey, JoinBucket<T>>) => void,
    thisArg?: unknown) {
    for (const [key, value] of this) fn.call(thisArg, value, key, this);
  }
}
