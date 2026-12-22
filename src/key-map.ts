import { structuralKey } from './structural-key.js';

interface SparkKeyEntry<K, V> {
  readonly key: K;
  value: V;
}

/** Keyed state with structural equality for supported object keys. */
export class SparkKeyMap<K, V> implements Iterable<[K, V]> {
  readonly #identityEntries = new Map<unknown, SparkKeyEntry<K, V>>();
  readonly #structuralEntries = new Map<string, SparkKeyEntry<K, V>>();
  readonly #insertionOrder: SparkKeyEntry<K, V>[] = [];

  get size(): number {
    return this.#insertionOrder.length;
  }

  get(key: K): V | undefined {
    return this.#find(key)?.value;
  }

  has(key: K): boolean {
    return this.#find(key) !== undefined;
  }

  set(key: K, value: V): this {
    const structure = objectKey(key);
    if (structure === undefined) {
      const existing = this.#identityEntries.get(key);
      if (existing !== undefined) {
        existing.value = value;
      } else {
        const entry = { key, value };
        this.#identityEntries.set(key, entry);
        this.#insertionOrder.push(entry);
      }
      return this;
    }

    const existing = this.#structuralEntries.get(structure);
    if (existing !== undefined) {
      existing.value = value;
      return this;
    }
    const entry = { key, value };
    this.#structuralEntries.set(structure, entry);
    this.#insertionOrder.push(entry);
    return this;
  }

  *keys(): IterableIterator<K> {
    for (const entry of this.#insertionOrder) yield entry.key;
  }

  *values(): IterableIterator<V> {
    for (const entry of this.#insertionOrder) yield entry.value;
  }

  *entries(): IterableIterator<[K, V]> {
    for (const entry of this.#insertionOrder) yield [entry.key, entry.value];
  }

  [Symbol.iterator](): IterableIterator<[K, V]> {
    return this.entries();
  }

  #find(key: K): SparkKeyEntry<K, V> | undefined {
    const structure = objectKey(key);
    return structure === undefined
      ? this.#identityEntries.get(key)
      : this.#structuralEntries.get(structure);
  }
}

function objectKey(key: unknown): string | undefined {
  return key !== null && typeof key === 'object' ? structuralKey(key) : undefined;
}
