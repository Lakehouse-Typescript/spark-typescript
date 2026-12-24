import { structuralKey } from './structural-key.js';

/** One key and its state. Callers may replace `value` in place. */
export interface SparkKeyEntry<K, V> {
  readonly key: K;
  /** The encoded contents of an object key, or `undefined` for other keys. */
  readonly structure: string | undefined;
  value: V;
}

/** Encodes an object key once so several lookups can share the result. */
export function keyStructure(key: unknown): string | undefined {
  return key !== null && typeof key === 'object' ? structuralKey(key) : undefined;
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
    return this.find(key)?.value;
  }

  has(key: K): boolean {
    return this.find(key) !== undefined;
  }

  set(key: K, value: V): this {
    const structure = keyStructure(key);
    const existing = this.find(key, structure);
    if (existing === undefined) this.add(key, value, structure);
    else existing.value = value;
    return this;
  }

  find(key: K, structure = keyStructure(key)): SparkKeyEntry<K, V> | undefined {
    return structure === undefined
      ? this.#identityEntries.get(key)
      : this.#structuralEntries.get(structure);
  }

  /** Adds a key that is known to be absent. */
  add(key: K, value: V, structure = keyStructure(key)): SparkKeyEntry<K, V> {
    const entry = { key, structure, value };
    if (structure === undefined) this.#identityEntries.set(key, entry);
    else this.#structuralEntries.set(structure, entry);
    this.#insertionOrder.push(entry);
    return entry;
  }

  /** The entries in insertion order. */
  get records(): readonly SparkKeyEntry<K, V>[] {
    return this.#insertionOrder;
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
}
