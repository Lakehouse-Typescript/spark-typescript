import type { JoinKey } from './hash-join.js';

export interface JoinRuntimeFilter {
  readonly column: number;
  readonly values: readonly (number | bigint)[];
}

export const standardRuntimeFilterKeyCap = 262_144;
export const smallIndexKeyCap = 32_768;
export const maxNarrowScanKeyColumns = 2;

export function runtimeFilterKeyLimit(distinct: number, narrowScan: boolean): number {
  return narrowScan
    ? Math.min(400_000, distinct / 3)
    : Math.max(
        Math.min(standardRuntimeFilterKeyCap, distinct / 6),
        Math.min(smallIndexKeyCap, distinct / 3),
      );
}

export function integerJoinFilter(
  column: number,
  type: 'integer' | 'bigint',
  keys: ReadonlyMap<JoinKey, unknown> | ReadonlySet<JoinKey>,
  limit: number,
): JoinRuntimeFilter | undefined {
  if (!keys.size || keys.size > limit) return;
  const values: (number | bigint)[] = [];
  for (const key of keys.keys()) {
    if (typeof key === 'string') return;
    if (typeof key === 'number') {
      if (!Number.isSafeInteger(key)) return;
      if (type === 'integer' && (key < -2147483648 || key > 2147483647)) return;
    } else if (type === 'integer' || key < -(1n << 63n) || key >= (1n << 63n)) {
      return;
    }
    values.push(key);
  }
  return { column, values };
}

export function addJoinFilter(filters: JoinRuntimeFilter[], filter: JoinRuntimeFilter): void {
  const position = filters.findIndex(({ column }) => column === filter.column);
  const previous = filters[position];
  if (!previous) filters.push(filter);
  else if (filter.values.length < previous.values.length) filters[position] = filter;
}

/** The planner supplies direct equalities for joins where both sides may be filtered. */
export function propagateJoinFilters(
  leftWidth: number,
  keys: readonly (readonly [number, number])[],
  kept: readonly number[] | undefined,
  filters: readonly JoinRuntimeFilter[] | undefined,
  compatible: (left: number, right: number) => boolean,
) {
  const leftFilters: JoinRuntimeFilter[] = [];
  const rightFilters: JoinRuntimeFilter[] = [];
  for (const filter of filters ?? []) {
    const slot = kept?.[filter.column] ?? filter.column;
    const leftSide = slot < leftWidth;
    const position = leftSide ? slot : slot - leftWidth;
    addJoinFilter(leftSide ? leftFilters : rightFilters, { ...filter, column: position });
    for (const [left, right] of keys) {
      if ((leftSide ? left : right) !== position || !compatible(left, right)) continue;
      addJoinFilter(leftSide ? rightFilters : leftFilters, {
        ...filter, column: leftSide ? right : left,
      });
    }
  }
  return { leftFilters, rightFilters };
}
