import { estimatedJoinInputBytes, type JoinInputEstimate } from './planning.js';
/** Building on the unpreserved side avoids tracking and emitting unmatched entries. */
const unpreservedJoinBuildCostRatio = 4;

export function preferRightBuild(
  left: number,
  right: number,
  preserveLeft: boolean,
  preserveRight: boolean,
): boolean {
  if (preserveLeft && !preserveRight) {
    return right <= left * unpreservedJoinBuildCostRatio;
  }
  if (preserveRight && !preserveLeft) {
    return right * unpreservedJoinBuildCostRatio < left;
  }
  return right <= left;
}

interface JoinSide<R, E, F> {
  relation: R;
  keys: readonly number[];
  expressions: readonly E[] | undefined;
  filters: F[];
  preserve: boolean;
  needsPayload: boolean;
}

/** Orient keys, filters and output together after runtime filters are available. */
export function planJoinInputs<R extends JoinInputEstimate, E, F>(
  left: JoinSide<R, E, F>,
  right: JoinSide<R, E, F>,
  defaultBuildRight: boolean,
  filteredSize?: (relation: R, filters: readonly F[]) => number,
  requireRightBuild = false,
) {
  // Semi and anti joins emit probe rows, so the left input must remain the probe.
  const buildRight = requireRightBuild ? true
    : filteredSize && (left.filters.length || right.filters.length)
      ? preferRightBuild(
          estimatedJoinInputBytes(left.relation, filteredSize(left.relation, left.filters)),
          estimatedJoinInputBytes(right.relation, filteredSize(right.relation, right.filters)),
          left.preserve, right.preserve,
        )
      : defaultBuildRight;
  const build = buildRight ? right : left;
  const probe = buildRight ? left : right;
  return {
    buildRight,
    build: build.relation,
    probe: probe.relation,
    buildKeys: build.keys,
    probeKeys: probe.keys,
    buildKeyExpressions: build.expressions,
    probeKeyExpressions: probe.expressions,
    buildFilters: build.filters,
    probeFilters: probe.filters,
    keepBuild: build.preserve,
    keepProbe: probe.preserve,
    countBuildKeys: !build.preserve && !build.needsPayload,
    combine<T>(probeRow: readonly T[], buildRow: readonly T[]) {
      return buildRight ? probeRow.concat(buildRow) : buildRow.concat(probeRow);
    },
  };
}

export interface JoinStorageInput {
  readonly hashJoin: boolean;
  readonly spillLimit?: number | undefined;
  readonly automatic: boolean;
  readonly spillAvailable: boolean;
  readonly availableBytes?: number | undefined;
  readonly buildBytes?: number | undefined;
}

/** Select spill storage early when a known build estimate exceeds the budget. */
export function planJoinStorage(input: JoinStorageInput): 'memory' | 'adaptive' | 'spill' {
  if (!input.hashJoin || input.spillLimit === undefined) return 'memory';
  if (!input.automatic) return 'spill';
  if (input.spillAvailable && input.availableBytes !== undefined &&
      input.buildBytes !== undefined && Number.isFinite(input.buildBytes) &&
      input.buildBytes > input.availableBytes) return 'spill';
  return 'adaptive';
}
