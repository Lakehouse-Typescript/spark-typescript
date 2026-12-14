import { serialize } from 'node:v8';

interface SparkKeyEntry<K, V> {
  readonly key: K;
  value: V;
  readonly bytes?: Buffer;
}

/** Keyed state with serialization equality for serializable object keys. */
export class SparkKeyMap<K, V> implements Iterable<[K, V]> {
  readonly #identityEntries = new Map<unknown, SparkKeyEntry<K, V>>();
  readonly #serializedEntries = new Map<number, SparkKeyEntry<K, V>[]>();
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
    const bytes = serializeObjectKey(key);
    if (bytes === undefined) {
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

    const hash = hashBytes(bytes);
    let bucket = this.#serializedEntries.get(hash);
    const existing = bucket?.find((entry) => entry.bytes?.equals(bytes));
    if (existing !== undefined) {
      existing.value = value;
      return this;
    }
    const entry = { key, value, bytes };
    if (bucket === undefined) {
      bucket = [];
      this.#serializedEntries.set(hash, bucket);
    }
    bucket.push(entry);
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
    const bytes = serializeObjectKey(key);
    if (bytes === undefined) return this.#identityEntries.get(key);
    return this.#serializedEntries.get(hashBytes(bytes))
      ?.find((entry) => entry.bytes?.equals(bytes));
  }
}

function serializeObjectKey(key: unknown): Buffer | undefined {
  if (key === null || (typeof key !== 'object' && typeof key !== 'function')) {
    return undefined;
  }
  try {
    return serialize(key);
  } catch {
    return undefined;
  }
}

function hashBytes(bytes: Uint8Array): number {
  let hash = 0x811c9dc5;
  for (const byte of bytes) hash = Math.imul(hash ^ byte, 0x01000193);
  return hash | 0;
}
