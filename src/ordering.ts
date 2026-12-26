/** Compares supported values by type and, for collections, lexicographically. */
export function compareValues(left: unknown, right: unknown): number {
  const direct = compareDirectly(left, right);
  if (direct !== undefined) return direct;
  const leftAncestors = new Map<object, number>();
  const rightAncestors = new Map<object, number>();
  const compare = (a: unknown, b: unknown): number => {
    if (Object.is(a, b)) return 0;
    if (a === null) return -1;
    if (b === null) return 1;
    if (a === undefined) return -1;
    if (b === undefined) return 1;
    const aKind = kindOf(a);
    const bKind = kindOf(b);
    if (aKind !== bKind) return rank(aKind) - rank(bKind) || compareText(aKind, bKind);
    if (typeof a === 'number' && typeof b === 'number') {
      if (Number.isNaN(a)) return Number.isNaN(b) ? 0 : 1;
      if (Number.isNaN(b)) return -1;
      if (a === 0 && b === 0) return Object.is(a, -0) ? -1 : 1;
      return a < b ? -1 : 1;
    }
    if (typeof a === 'bigint' && typeof b === 'bigint') return a < b ? -1 : 1;
    if (typeof a === 'string' && typeof b === 'string') return a < b ? -1 : 1;
    if (typeof a === 'boolean' && typeof b === 'boolean') return a ? 1 : -1;
    if (aKind === 'date') {
      return compare((a as Date).getTime(), (b as Date).getTime());
    }
    if (typeof a !== 'object' || typeof b !== 'object') {
      return compareText(asText(a), asText(b));
    }
    const aRef = leftAncestors.get(a);
    const bRef = rightAncestors.get(b);
    if (aRef !== undefined || bRef !== undefined) {
      if (aRef === undefined) return 1;
      if (bRef === undefined) return -1;
      return aRef - bRef;
    }
    leftAncestors.set(a, leftAncestors.size);
    rightAncestors.set(b, rightAncestors.size);
    try {
      if (aKind === 'array') {
        const aa = a as unknown[];
        const bb = b as unknown[];
        for (let index = 0; index < Math.min(aa.length, bb.length); index += 1) {
          const aHas = Object.hasOwn(aa, index);
          const bHas = Object.hasOwn(bb, index);
          if (aHas !== bHas) return aHas ? 1 : -1;
          if (aHas) {
            const result = compare(aa[index], bb[index]);
            if (result !== 0) return result;
          }
        }
        if (aa.length !== bb.length) return aa.length - bb.length;
        const extra = (value: unknown[]): string[] => Object.keys(value).filter((key) =>
          !/^(0|[1-9]\d*)$/u.test(key) || Number(key) >= value.length).sort();
        return compareProperties(aa, bb, extra(aa), extra(bb));
      }
      if (aKind === 'object') {
        return compareProperties(a, b, Object.keys(a).sort(), Object.keys(b).sort());
      }
      if (aKind === 'map' || aKind === 'set') {
        const aa = Array.from(a as Iterable<unknown>);
        const bb = Array.from(b as Iterable<unknown>);
        return compare(aa, bb);
      }
      if (aKind === 'regexp') {
        const aa = a as RegExp;
        const bb = b as RegExp;
        return compareText(aa.source, bb.source) || compareText(aa.flags, bb.flags);
      }
      if (aKind.startsWith('bytes:')) {
        const bytes = (value: object): Buffer => ArrayBuffer.isView(value)
          ? Buffer.from(value.buffer, value.byteOffset, value.byteLength)
          : Buffer.from(value as ArrayBuffer);
        return Buffer.compare(bytes(a), bytes(b));
      }
      return compareText(asText(a), asText(b));
    } finally {
      leftAncestors.delete(a);
      rightAncestors.delete(b);
    }
  };
  const compareProperties = (
    a: object, b: object, aKeys: readonly string[], bKeys: readonly string[],
  ): number => {
    for (let index = 0; index < Math.min(aKeys.length, bKeys.length); index += 1) {
      const aKey = aKeys[index]!;
      const bKey = bKeys[index]!;
      const result = compareText(aKey, bKey) ||
        compare((a as Record<string, unknown>)[aKey], (b as Record<string, unknown>)[bKey]);
      if (result !== 0) return result;
    }
    return aKeys.length - bKeys.length;
  };
  return compare(left, right);
}

/** Orders numbers, strings and arrays that differ in such an element. */
function compareDirectly(left: unknown, right: unknown): number | undefined {
  if (typeof left === 'number' && typeof right === 'number') {
    if (left < right) return -1;
    if (left > right) return 1;
    return left === right && left !== 0 ? 0 : undefined;
  }
  if (typeof left === 'string' && typeof right === 'string') return compareText(left, right);
  if (!Array.isArray(left) || !Array.isArray(right)) return undefined;
  const length = Math.min(left.length, right.length);
  for (let index = 0; index < length; index += 1) {
    const a: unknown = left[index];
    const b: unknown = right[index];
    const kind = typeof a;
    if (kind !== typeof b || (kind !== 'number' && kind !== 'string')) return undefined;
    const compared = compareDirectly(a, b);
    if (compared !== 0) return compared;
  }
  // Equal prefixes can still differ in length or named properties.
  return undefined;
}

function kindOf(value: unknown): string {
  if (typeof value !== 'object' || value === null) return typeof value;
  if (Array.isArray(value)) return 'array';
  const tag = Object.prototype.toString.call(value);
  switch (tag) {
    case '[object Date]': return 'date';
    case '[object RegExp]': return 'regexp';
    case '[object Map]': return 'map';
    case '[object Set]': return 'set';
    case '[object ArrayBuffer]': return 'bytes:ArrayBuffer';
    case '[object Object]': return 'object';
    default:
      return ArrayBuffer.isView(value)
        ? `bytes:${Buffer.isBuffer(value) ? 'Buffer' : tag}`
        : 'other';
  }
}

function rank(kind: string): number {
  switch (kind) {
    case 'boolean': return 0;
    case 'number': return 1;
    case 'bigint': return 2;
    case 'string': return 3;
    case 'date': return 4;
    case 'symbol': return 5;
    case 'array': return 6;
    case 'object': return 7;
    case 'regexp': return 8;
    case 'map': return 9;
    case 'set': return 10;
    case 'function': return 12;
    default: return kind.startsWith('bytes:') ? 11 : 13;
  }
}

function compareText(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

function asText(value: unknown): string {
  try {
    return String(value);
  } catch {
    return Object.prototype.toString.call(value);
  }
}

export function sortValues<T>(values: T[], compare: (left: T, right: T) => number): T[] {
  if (!values.some((value) => value === undefined)) return values.sort(compare);
  // Decorate undefined values so Array.sort passes them to the comparator.
  return values.map((value) => ({ value }))
    .sort((left, right) => compare(left.value, right.value))
    .map(({ value }) => value);
}

/**
 * Keep the first rows among ties using stable sorts of bounded batches.
 * After each trim the row at limit - 1 is a cutoff for the next batch.
 */
export function orderedCandidates<T>(limit: number, compare: (left: T, right: T) => number) {
  let values: T[] = [];

  function trim(): void {
    values = sortValues(values, compare);
    values.length = limit;
  }

  function add(value: T): void {
    if (values.length < limit) {
      values.push(value);
      if (values.length === limit && limit > 1) trim();
      return;
    }
    // A later tie cannot displace any of the first limit rows.
    if (compare(value, values[limit - 1]!) < 0) {
      if (limit === 1) values[0] = value;
      else {
        values.push(value);
        if (values.length === limit * 2) trim();
      }
    }
  }

  function finish(): T[] {
    if (values.length < limit) return sortValues(values, compare);
    if (values.length > limit) trim();
    return values;
  }
  return { add, finish };
}

/** Merge sorted partition results, preferring the earlier partition for equal rows. */
export function mergeOrderedCandidates<T>(
  partitions: readonly T[][],
  limit: number,
  compare: (left: T, right: T) => number,
): T[] {
  type Head = { rows: T[]; partition: number; index: number };
  const heads: Head[] = [];
  for (const [partition, rows] of partitions.entries()) {
    if (rows.length) heads.push({ rows, partition, index: 0 });
  }
  const rank = (a: Head, b: Head) =>
    compare(a.rows[a.index]!, b.rows[b.index]!) || a.partition - b.partition;
  function siftDown(index: number): void {
    const entry = heads[index]!;
    for (;;) {
      let child = index * 2 + 1;
      if (child >= heads.length) break;
      if (child + 1 < heads.length && rank(heads[child + 1]!, heads[child]!) < 0) child++;
      if (rank(entry, heads[child]!) <= 0) break;
      heads[index] = heads[child]!;
      index = child;
    }
    heads[index] = entry;
  }

  for (let i = Math.floor(heads.length / 2) - 1; i >= 0; i--) siftDown(i);
  const result: T[] = [];
  while (heads.length) {
    const first = heads[0]!;
    result.push(first.rows[first.index++]!);
    if (result.length === limit) break;
    if (first.index === first.rows.length) {
      const last = heads.pop()!;
      if (!heads.length) break;
      heads[0] = last;
    }
    siftDown(0);
  }
  return result;
}
