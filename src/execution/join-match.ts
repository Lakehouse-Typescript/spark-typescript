import type { JoinMatch } from './hash-join.js';

type Row<T> = readonly T[];

export interface JoinMatchPlan<T> {
  readonly leftWidth: number;
  readonly rightWidth: number;
  readonly buildRight: boolean;
  readonly keepBuild: boolean;
  /** Output slots in logical left-then-right coordinates, in requested order. */
  readonly kept: readonly number[] | undefined;
  /** Slots read by the residual predicate. Undefined means it needs the complete row. */
  readonly predicateSlots: readonly number[] | undefined;
  readonly accepts: ((row: Row<T>) => boolean) | undefined;
  /** A custom projection, e.g. coalesced USING columns, needs the complete row. */
  readonly project: ((row: Row<T>) => Row<T>) | undefined;
  combine(probe: Row<T>, build: Row<T>): Row<T>;
  value(row: Row<T>, slot: number): T;
}

/** Compile once per join. The probe may be reused only for a single candidate. */
export function createJoinMatch<T>(plan: JoinMatchPlan<T>): JoinMatch<T> {
  const { leftWidth, rightWidth, buildRight, keepBuild, kept, predicateSlots,
    accepts, project, combine, value } = plan;
  if (project || !kept || (accepts && !predicateSlots)) {
    return (probe, entry) => {
      const joined = combine(probe, entry.row);
      if (accepts && !accepts(joined)) return;
      if (keepBuild) entry.matched = true;
      return project ? project(joined) : kept ? kept.map(slot => value(joined, slot)) : joined;
    };
  }

  const offset = buildRight ? 0 : leftWidth;
  const identity = kept.length === (buildRight ? leftWidth : rightWidth) &&
    kept.every((slot, i) => slot === offset + i);
  // Earlier writes must never overwrite a slot needed by a later read.
  const compact = buildRight && !keepBuild &&
    kept.every((slot, i) => i === 0 || slot > kept[i - 1]!);
  const scratch = new Array<T>(leftWidth + rightWidth);
  return (probe, entry, reusable) => {
    const left = buildRight ? probe : entry.row;
    const right = buildRight ? entry.row : probe;
    if (accepts) {
      for (const slot of predicateSlots!) {
        scratch[slot] = slot < leftWidth ? value(left, slot) : value(right, slot - leftWidth);
      }
      if (!accepts(scratch)) return;
    }
    if (keepBuild) entry.matched = true;
    if (identity) return probe;
    const output: T[] = reusable && compact && Array.isArray(probe) && !Object.isFrozen(probe)
      ? probe : new Array<T>(kept.length);
    for (let i = 0; i < kept.length; i++) {
      const slot = kept[i]!;
      output[i] = slot < leftWidth ? value(left, slot) : value(right, slot - leftWidth);
    }
    output.length = kept.length;
    return output;
  };
}
