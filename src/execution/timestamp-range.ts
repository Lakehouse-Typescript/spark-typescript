type TimestampBound = {
  op: 'gte' | 'lt';
  column: readonly [string];
  value: bigint;
};

type TimestampRange = TimestampBound | {
  op: 'and' | 'or';
  predicates: TimestampBound[];
};

/** Translate a comparison on a UTC calendar date into signed 64-bit timestamp bounds. */
export function timestampDayRange(
  name: string,
  day: number,
  precision: 'us' | 'ns',
  op: 'eq' | 'neq' | 'lt' | 'lte' | 'gt' | 'gte',
): TimestampRange | undefined {
  if (!Number.isSafeInteger(day)) return;
  const unitsPerDay = precision === 'ns' ? 86_400_000_000_000n : 86_400_000_000n;
  const start = BigInt(day) * unitsPerDay;
  const end = start + unitsPerDay;
  const limit = 1n << 63n;
  if (start < -limit || end >= limit) return;
  const column: [string] = [name];
  switch (op) {
    case 'eq':
      return { op: 'and', predicates: [
        { op: 'gte', column, value: start },
        { op: 'lt', column, value: end },
      ] };
    case 'neq':
      return { op: 'or', predicates: [
        { op: 'lt', column, value: start },
        { op: 'gte', column, value: end },
      ] };
    case 'lt':
    case 'gte':
      return { op, column, value: start };
    case 'lte':
      return { op: 'lt', column, value: end };
    case 'gt':
      return { op: 'gte', column, value: end };
  }
}
