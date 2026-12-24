import { PackedKeyCounts } from './packed-key-counts.js';
import type { JoinKey } from '../hash-join.js';
import { addJoinedCount } from '../join-count.js';
import type { MemoryReservation } from '../memory.js';
import { memoryEstimateBytes as bytes } from '../memory-estimates.js';

type Budget = Pick<MemoryReservation<JoinKey>, 'value' | 'adjust'>;
type Count = number | bigint;
const width = 256;
const entryBytes = bytes.hashEntryKey + bytes.hashEntryValue + bytes.number;
const pageBytes = width * Uint32Array.BYTES_PER_ELEMENT + bytes.typedArrayView;
const promoteAt = Math.ceil(pageBytes / entryBytes);
const maxCount = 0xffff_ffff;

/** Hash by integer range, then use direct addressing only for populated ranges. */
export class PartitionedCounts {
  readonly #pages = new Map<number, Uint32Array | Map<number, number>>();
  readonly #other = new Map<JoinKey, Count>();

  readonly #packed: PackedKeyCounts | undefined;
  constructor(private readonly memory?: Budget, packStrings = false) {
    if (packStrings && memory) this.#packed = new PackedKeyCounts(memory);
  }

  add(key: JoinKey) {
    if (this.#packed && typeof key === 'string') {
      const previous = this.#packed.lookup(key, true);
      if (previous === maxCount) this.#overflow(key);
      if (previous !== undefined) return;
    }
    if (typeof key !== 'number' || !Number.isSafeInteger(key)) {
      addJoinedCount(this.#other, key, 1, this.memory);
      return;
    }
    const base = Math.floor(key / width) * width;
    const slot = key - base;
    let page = this.#pages.get(base);
    if (!page) {
      this.memory?.adjust(entryBytes + bytes.container);
      page = new Map<number, number>();
      this.#pages.set(base, page);
    }
    if (page instanceof Uint32Array) {
      const count = page[slot]!;
      if (count === maxCount) this.#overflow(key);
      else page[slot] = count + 1;
      return;
    }
    const count = page.get(slot);
    if (count === maxCount) {
      this.#overflow(key);
    } else if (count !== undefined) {
      page.set(slot, count + 1);
    } else if (page.size + 1 >= promoteAt) {
      this.memory?.adjust(pageBytes - bytes.container - page.size * entryBytes);
      const dense = new Uint32Array(width);
      for (const [index, n] of page) dense[index] = n;
      dense[slot] = 1;
      this.#pages.set(base, dense);
    } else {
      this.memory?.adjust(entryBytes);
      page.set(slot, 1);
    }
  }

  #overflow(key: number | string) {
    addJoinedCount(this.#other, key, this.#other.has(key) ? 1 : maxCount + 1, this.memory);
  }

  get(key: JoinKey): Count | undefined {
    if (this.#packed && typeof key === 'string') {
      const n = this.#packed.lookup(key, false);
      return n === maxCount ? this.#other.get(key) ?? n : n ?? this.#other.get(key);
    }
    if (typeof key !== 'number' || !Number.isSafeInteger(key)) return this.#other.get(key);
    const base = Math.floor(key / width) * width;
    const page = this.#pages.get(base);
    if (!page) return;
    const n = page instanceof Uint32Array ? page[key - base] : page.get(key - base);
    return n === maxCount ? this.#other.get(key) ?? n : n || undefined;
  }

  *[Symbol.iterator](): Generator<[JoinKey, Count]> {
    for (const [base, page] of this.#pages) {
      for (const [slot, n] of page.entries()) {
        if (n && (n !== maxCount || !this.#other.has(base + slot))) yield [base + slot, n];
      }
    }
    if (this.#packed) {
      for (const pair of this.#packed.entries()) {
        if (pair[1] !== maxCount || !this.#other.has(pair[0])) yield pair;
      }
    }
    yield* this.#other;
  }

  clear() {
    this.#packed?.clear();
    this.#pages.clear();
    this.#other.clear();
  }
}
