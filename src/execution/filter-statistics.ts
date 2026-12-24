export const filterSelectivity = Object.freeze({
  unknownPredicate: 0.25,
  likePredicate: 0.1,
  noHeuristic: 1,
});

export interface FilterPointDomain {
  readonly slot: number;
  readonly values: Set<string>;
}

interface FilterColumnStatistics {
  readonly distinctValues?: number | undefined;
}

function mergeValues(
  left: Set<string>, right: Set<string>, union: boolean,
): Set<string> {
  const [smaller, larger] =
    left.size <= right.size ? [left, right] : [right, left];
  if (union) {
    for (const value of smaller) larger.add(value);
    return larger;
  }
  for (const value of smaller) {
    if (!larger.has(value)) smaller.delete(value);
  }
  return smaller;
}

export function combineFilterDomains(
  left: FilterPointDomain | undefined,
  right: FilterPointDomain | undefined,
  union: boolean,
): FilterPointDomain | undefined {
  if (!left || !right || left.slot !== right.slot) return;
  return { slot: left.slot, values: mergeValues(left.values, right.values, union) };
}

export function distinctValueCount(
  column?: FilterColumnStatistics,
): number | undefined {
  const count = column?.distinctValues;
  return count !== undefined && Number.isFinite(count) && count >= 0
    ? count : undefined;
}

/** Estimate independent column domains and intersect predicates on the same column. */
export function estimateFilteredRows(
  rows: number,
  columns: readonly FilterColumnStatistics[],
  estimates: Iterable<FilterPointDomain | number>,
): number {
  let matchingFraction = 1;
  const valuesByColumn = new Map<number, Set<string>>();
  for (const estimate of estimates) {
    if (typeof estimate === 'number') {
      matchingFraction *= estimate;
    } else {
      const { slot, values } = estimate;
      const existing = valuesByColumn.get(slot);
      valuesByColumn.set(slot, existing ? mergeValues(existing, values, false) : values);
    }
  }
  for (const [slot, values] of valuesByColumn) {
    if (!values.size) return 0;
    const count = distinctValueCount(columns[slot]);
    if (count === undefined) throw new Error('Missing distinct count for filter domain');
    if (count === 0) return 0;
    matchingFraction *= Math.min(1, values.size / count);
  }
  return matchingFraction === 1
    ? rows : Math.min(rows, Math.max(1, rows * matchingFraction));
}
