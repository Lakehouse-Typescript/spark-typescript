import type { MemoryReservation } from '../memory.js';

type Budget = Pick<MemoryReservation<unknown>, 'adjust'>;
const pageSize = 16384;
const initialSlots = 256;
const partitionCount = 64;
const maxCount = 0xffff_ffff;

// Reserve zero as the empty slot. Each record stores length, count, then exact bytes.
const header = 5;
function hashKey(key: string) {
  let hash = 2166136261;
  for (let i = 0; i < key.length; i++) {
    const code = key.charCodeAt(i);
    if (code > 255) return;
    hash = Math.imul(hash ^ code, 16777619);
  }
  return (hash ^ (hash >>> 16)) >>> 0;
}

class Partition {
  private readonly pages: DataView[] = [];
  private slots: Uint32Array;
  private used = pageSize;
  private size = 0;

  constructor(private readonly budget: Budget) {
    budget.adjust(initialSlots * 8 + 256);
    this.slots = new Uint32Array(initialSlots * 2);
  }

  private grow() {
    const old = this.slots;
    this.budget.adjust(old.byteLength * 2);
    const slots = new Uint32Array(old.length * 2);
    for (let i = 0; i < old.length; i += 2) {
      const pointer = old[i]!;
      if (!pointer) continue;
      const hash = old[i + 1]!;
      let j = (hash * 2) & (slots.length - 1);
      while (slots[j]) j = (j + 2) & (slots.length - 1);
      slots[j] = pointer;
      slots[j + 1] = hash;
    }
    this.slots = slots;
    this.budget.adjust(-old.byteLength);
  }

  lookup(key: string, hash: number, insert: boolean): number | undefined {
    const slots = this.slots;
    let i = (hash * 2) & (slots.length - 1);
    while (slots[i]) {
      if (slots[i + 1] === hash) {
        const index = slots[i]! - 1;
        const page = this.pages[Math.floor(index / pageSize)]!;
        const offset = index % pageSize;
        if (page.getUint8(offset) === key.length) {
          let j = 0;
          while (j < key.length && page.getUint8(offset + header + j) === key.charCodeAt(j)) j++;
          if (j === key.length) {
            const n = page.getUint32(offset + 1);
            if (insert && n !== maxCount) page.setUint32(offset + 1, n + 1);
            return n;
          }
        }
      }
      i = (i + 2) & (slots.length - 1);
    }
    if (!insert) return;
    if (this.size * 8 >= slots.length * 3) {
      this.grow();
      return this.lookup(key, hash, true);
    }
    if (this.used + header + key.length > pageSize) {
      this.budget.adjust(pageSize + 128);
      this.pages.push(new DataView(new ArrayBuffer(pageSize)));
      this.used = 0;
    }
    const page = this.pages[this.pages.length - 1]!;
    const pointer = (this.pages.length - 1) * pageSize + this.used + 1;
    if (pointer > maxCount) throw new RangeError('Join partition exceeds 32-bit offsets');
    page.setUint8(this.used, key.length);
    page.setUint32(this.used + 1, 1);
    for (let j = 0; j < key.length; j++) page.setUint8(this.used + header + j, key.charCodeAt(j));
    this.used += header + key.length;
    slots[i] = pointer;
    slots[i + 1] = hash;
    this.size++;
    return 0;
  }

  *entries(): Generator<[string, number]> {
    for (let i = 0; i < this.slots.length; i += 2) {
      const pointer = this.slots[i]!;
      if (!pointer) continue;
      const page = this.pages[Math.floor((pointer - 1) / pageSize)]!;
      const offset = (pointer - 1) % pageSize;
      const length = page.getUint8(offset);
      const bytes = new Uint8Array(page.buffer, offset + header, length);
      yield [String.fromCharCode(...bytes), page.getUint32(offset + 1)];
    }
  }
}

export class PackedKeyCounts {
  private readonly partitions: Partition[] = [];
  constructor(private readonly budget: Budget) {}

  lookup(key: string, insert: boolean) {
    if (key.length > 255) return;
    const hash = hashKey(key);
    if (hash === undefined) return;
    const index = hash >>> 26;
    if (insert) this.partitions[index] ??= new Partition(this.budget);
    return this.partitions[index]?.lookup(key, hash, insert);
  }

  *entries() {
    for (let i = 0; i < partitionCount; i++) {
      const partition = this.partitions[i];
      if (partition) yield* partition.entries();
    }
  }

  clear() { this.partitions.length = 0; }
}
