export function compareValues(left: unknown, right: unknown): number {
  if (Object.is(left, right)) return 0;
  if (left === null) return -1;
  if (right === null) return 1;
  if (left === undefined) return -1;
  if (right === undefined) return 1;
  if (typeof left === 'number' && typeof right === 'number') {
    if (Number.isNaN(left)) return Number.isNaN(right) ? 0 : 1;
    if (Number.isNaN(right)) return -1;
    if (left === 0 && right === 0) return Object.is(left, -0) ? -1 : 1;
    return left < right ? -1 : 1;
  }
  if (typeof left === 'bigint' && typeof right === 'bigint') {
    return left < right ? -1 : 1;
  }
  if (typeof left === 'string' && typeof right === 'string') {
    return left < right ? -1 : 1;
  }
  if (left instanceof Date && right instanceof Date) {
    const leftTime = left.getTime();
    const rightTime = right.getTime();
    if (Number.isNaN(leftTime)) return Number.isNaN(rightTime) ? 0 : 1;
    if (Number.isNaN(rightTime)) return -1;
    return leftTime < rightTime ? -1 : leftTime > rightTime ? 1 : 0;
  }
  const leftKind = left instanceof Date ? 'date' : typeof left;
  const rightKind = right instanceof Date ? 'date' : typeof right;
  if (leftKind !== rightKind) {
    const rank = (kind: string): number => {
      switch (kind) {
        case 'boolean': return 0;
        case 'number': return 1;
        case 'bigint': return 2;
        case 'string': return 3;
        case 'date': return 4;
        case 'symbol': return 5;
        case 'object': return 6;
        case 'function': return 7;
        default: return 8;
      }
    };
    return rank(leftKind) - rank(rightKind);
  }
  const asText = (value: unknown): string => {
    try {
      return String(value);
    } catch {
      return Object.prototype.toString.call(value);
    }
  };
  const leftText = asText(left);
  const rightText = asText(right);
  return leftText < rightText ? -1 : leftText > rightText ? 1 : 0;
}

export function sortValues<T>(values: T[], compare: (left: T, right: T) => number): T[] {
  if (!values.some((value) => value === undefined)) return values.sort(compare);
  // Decorate undefined values so Array.sort passes them to the comparator.
  return values.map((value) => ({ value }))
    .sort((left, right) => compare(left.value, right.value))
    .map(({ value }) => value);
}
