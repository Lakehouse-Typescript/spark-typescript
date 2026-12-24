import type { PlanStep } from './profile.js';
import type { PartitionJoinMode } from './partition-plan.js';

export interface JoinStatistics {
  readonly distinctValues?: number | undefined;
}

export interface JoinInputEstimate {
  readonly estimatedRows?: number | undefined;
  /** Estimated retained bytes, including projected values and row overhead. */
  readonly estimatedBytes?: number | undefined;
}

const defaultJoinRowBytes = 64;

/** Scale known retained bytes for a filter or page over the same row shape. */
export function scaleInputBytes(input: JoinInputEstimate, rows?: number): number | undefined {
  const { estimatedBytes: bytes, estimatedRows: total } = input;
  if (bytes === undefined || !Number.isFinite(bytes) || bytes < 0) return;
  if (rows === undefined) return bytes;
  if (!Number.isFinite(rows) || rows < 0 || total === undefined ||
      !Number.isFinite(total) || total < 0) return;
  return total ? bytes * rows / total : rows ? undefined : 0;
}

/** Prefer projected source statistics, retaining a conservative estimate when unavailable. */
export function estimateProjectionBytes(
  input: JoinInputEstimate, rows: number | undefined, slots: readonly number[],
  projected?: JoinInputEstimate,
): number | undefined {
  if (projected?.estimatedBytes !== undefined) return scaleInputBytes(projected, rows);
  if (!slots.length) return rows === undefined ? undefined : rows * 32;
  const counts = new Map<number, number>();
  let multiplicity = 1;
  for (const slot of slots) {
    const count = (counts.get(slot) ?? 0) + 1;
    counts.set(slot, count);
    multiplicity = Math.max(multiplicity, count);
  }
  const bytes = scaleInputBytes(input, rows);
  return bytes === undefined ? undefined : bytes * multiplicity;
}

/** Scale retained size to a filtered row estimate when size statistics are available. */
export function estimatedJoinInputBytes(input: JoinInputEstimate, rows?: number): number {
  const bytes = input.estimatedBytes;
  const totalRows = input.estimatedRows;
  const count = rows ?? estimatedJoinInputRows(input);
  if (bytes !== undefined && Number.isFinite(bytes) && bytes >= 0) {
    if (rows === undefined) return bytes;
    if (totalRows !== undefined && Number.isFinite(totalRows) && totalRows > 0) {
      return bytes * count / totalRows;
    }
  }
  return count * defaultJoinRowBytes;
}

export function estimateJoinOutputBytes(
  mode: PartitionJoinMode, left: JoinInputEstimate, right: JoinInputEstimate,
  outputRows: number,
): number {
  const leftRows = estimatedJoinInputRows(left);
  const rightRows = estimatedJoinInputRows(right);
  const leftWidth = leftRows ? estimatedJoinInputBytes(left) / leftRows : defaultJoinRowBytes;
  const rightWidth = rightRows ? estimatedJoinInputBytes(right) / rightRows : defaultJoinRowBytes;
  return outputRows * (mode === 'semi' || mode === 'anti' ? leftWidth : leftWidth + rightWidth);
}

export function estimatedJoinInputRows(
  input: JoinInputEstimate, fallback = 100_000,
): number {
  const rows = input.estimatedRows;
  return rows !== undefined && Number.isFinite(rows) && rows >= 0 ? rows : fallback;
}

export function joinKeyGroups(
  left: JoinStatistics, right: JoinStatistics, leftRows: number, rightRows: number,
): number {
  if (left.distinctValues === 0 || right.distinctValues === 0) return 0;
  function distinct(column: JoinStatistics, rows: number) {
    const count = column.distinctValues;
    return count !== undefined && Number.isFinite(count) && count >= 0
      ? Math.min(rows, count) : rows;
  }
  return Math.max(
    distinct(left, leftRows),
    distinct(right, rightRows),
  );
}

/** Estimate an equality join from the same statistics used for join ordering. */
export function estimateJoinRows(
  leftRows: number,
  rightRows: number,
  keys: readonly (readonly [JoinStatistics, JoinStatistics])[],
): number {
  let groups = 1;
  for (const [left, right] of keys) {
    const keyGroups = joinKeyGroups(left, right, leftRows, rightRows);
    if (keyGroups === 0) return 0;
    groups = Math.max(groups, keyGroups);
  }
  return (leftRows * rightRows) / groups;
}

export function estimateJoinOutputRows(
  mode: PartitionJoinMode, leftRows: number, rightRows: number, innerRows: number,
): number {
  switch (mode) {
    case 'semi': return Math.min(leftRows, innerRows);
    // The overlap is unknown, so retain the left-side upper bound.
    case 'anti': return leftRows;
    case 'left': return Math.max(leftRows, innerRows);
    case 'right': return Math.max(rightRows, innerRows);
    case 'full': return Math.max(leftRows, rightRows, innerRows);
    case 'inner': return innerRows;
  }
}

export type InnerJoinPlan<R> = JoinInputEstimate & {
  readonly sources: bigint;
} & (
  | { readonly kind: 'input'; readonly relation: R }
  | {
      readonly kind: 'join';
      readonly left: InnerJoinPlan<R>;
      readonly right: InnerJoinPlan<R>;
    }
);

export type InnerJoinInput<R> = Extract<InnerJoinPlan<R>, { kind: 'input' }>;

interface JoinColumn {
  readonly column: JoinStatistics;
  readonly source: bigint;
}

export type JoinEquality = readonly [JoinColumn, JoinColumn];

export interface BoundJoinCondition<E, C> {
  readonly expression: E;
  readonly sources: bigint;
  readonly columns: readonly { readonly column: C }[];
  readonly key?: JoinEquality | undefined;
}

/** Place each bound predicate at the first join covering all its inputs. */
export function compileInnerJoin<R extends JoinInputEstimate, E, C>(
  relations: readonly R[],
  bind: (inputs: readonly InnerJoinInput<R>[]) => readonly BoundJoinCondition<E, C>[],
  join: (left: R, right: R, tests: E[], required: ReadonlySet<C> | undefined) => R,
  required?: ReadonlySet<C>,
  defaultRows = 100_000,
): R {
  const inputs = relations.map((relation, index): InnerJoinInput<R> => ({
    kind: 'input', relation, sources: 1n << BigInt(index),
    estimatedRows: relation.estimatedRows, estimatedBytes: relation.estimatedBytes,
  }));
  const conditions = bind(inputs);
  const keys = conditions.flatMap(({ key }) => key ? [key] : []);
  const { plan, strategy } = planInnerJoin(inputs, keys, defaultRows);

  function lower(node: InnerJoinPlan<R>, output: ReadonlySet<C> | undefined): R {
    if (node.kind === 'input') return node.relation;
    const { left, right } = node;
    const tests: E[] = [];
    const needed = output && new Set(output);
    for (const { expression, sources, columns } of conditions) {
      if ((sources & node.sources) !== sources ||
          !(sources & left.sources) || !(sources & right.sources)) continue;
      tests.push(expression);
      // Children must retain keys consumed here even when the output drops them.
      if (needed) for (const { column } of columns) needed.add(column);
    }
    return join(lower(left, needed), lower(right, needed), tests, output);
  }
  return lower(plan, strategy === 'cost' ? required : undefined);
}

export function planInnerJoin<R>(
  inputs: readonly InnerJoinInput<R>[],
  keys: readonly JoinEquality[],
  defaultRows = 100_000,
) {
  if (!inputs.length) throw new RangeError('Expected at least one join input');
  const rowsFor = (plan: JoinInputEstimate) => estimatedJoinInputRows(plan, defaultRows);
  function requireValue<T>(value: T | undefined, message: string): T {
    if (value === undefined) throw new Error(message);
    return value;
  }

  function estimateBoundJoin(
    left: InnerJoinPlan<R>,
    right: InnerJoinPlan<R>,
    keys: readonly JoinEquality[],
  ): {
    estimatedRows: number;
    hasKeys: boolean;
  } {
    const leftRows = rowsFor(left);
    const rightRows = rowsFor(right);
    const matched: (readonly [JoinStatistics, JoinStatistics])[] = [];
    for (const [leftKey, rightKey] of keys) {
      if (leftKey.source & left.sources && rightKey.source & right.sources) {
        matched.push([leftKey.column, rightKey.column]);
      } else if (
        rightKey.source & left.sources && leftKey.source & right.sources
      ) {
        matched.push([rightKey.column, leftKey.column]);
      }
    }
    return {
      estimatedRows: estimateJoinRows(leftRows, rightRows, matched),
      hasKeys: matched.length > 0,
    };
  }

  interface JoinChoice {
    readonly plan: InnerJoinPlan<R>;
    readonly cost: number;
    readonly cartesianJoins: number;
  }

  function costBasedJoin(
    inputs: readonly InnerJoinInput<R>[],
    keys: readonly JoinEquality[],
  ): InnerJoinPlan<R> {
    const size = 1 << inputs.length;
    const choices = new Array<JoinChoice>(size);
    for (const [index, input] of inputs.entries()) {
      choices[1 << index] = { plan: input, cost: 0, cartesianJoins: 0 };
    }
    for (let set = 1; set < size; set++) {
      if (choices[set]) {
        continue;
      }
      let best: JoinChoice | undefined;
      for (let subset = (set - 1) & set; subset; subset = (subset - 1) & set) {
        const other = set ^ subset;
        if (subset > other) {
          continue;
        }
        const leftChoice = requireValue(
          choices[subset],
          'Missing left join plan',
        );
        const rightChoice = requireValue(
          choices[other],
          'Missing right join plan',
        );
        const { plan: left } = leftChoice;
        const { plan: right } = rightChoice;
        const { estimatedRows, hasKeys } = estimateBoundJoin(left, right, keys);
        const cartesianJoins =
          leftChoice.cartesianJoins +
          rightChoice.cartesianJoins +
          Number(!hasKeys);
        const hasSizes = left.estimatedBytes !== undefined || right.estimatedBytes !== undefined;
        const outputBytes = hasSizes ? estimateJoinOutputBytes('inner', left, right, estimatedRows) : undefined;
        const cost =
          leftChoice.cost +
          rightChoice.cost +
          (outputBytes === undefined ? estimatedRows : outputBytes / defaultJoinRowBytes) +
          Math.min(estimatedJoinInputBytes(left), estimatedJoinInputBytes(right)) / defaultJoinRowBytes;
        if (
          best &&
          (cartesianJoins > best.cartesianJoins ||
            (cartesianJoins === best.cartesianJoins && cost >= best.cost))
        ) {
          continue;
        }
        best = {
          plan: {
            kind: 'join',
            left,
            right,
            sources: left.sources | right.sources,
            estimatedRows,
            estimatedBytes: outputBytes,
          },
          cost,
          cartesianJoins,
        };
      }
      choices[set] = requireValue(best, 'No join plan for the input set');
    }
    return requireValue(choices[size - 1], 'Missing selected join plan').plan;
  }

  function greedyJoin(
    inputs: readonly InnerJoinInput<R>[],
    keys: readonly JoinEquality[],
  ): InnerJoinPlan<R> {
    const remaining = [...inputs].sort(
      (leftInput, rightInput) => rowsFor(leftInput) - rowsFor(rightInput),
    );
    let result: InnerJoinPlan<R> = requireValue(
      remaining.shift(),
      'Missing join input',
    );
    while (remaining.length) {
      let bestIndex = 0;
      let bestCost = Infinity;
      let foundJoin = false;
      for (const [index, next] of remaining.entries()) {
        const { estimatedRows: cost, hasKeys } = estimateBoundJoin(
          result,
          next,
          keys,
        );
        if (foundJoin && !hasKeys) {
          continue;
        }
        if ((!foundJoin && hasKeys) || cost < bestCost) {
          bestIndex = index;
          bestCost = cost;
          foundJoin = hasKeys;
        }
      }
      const next = requireValue(
        remaining.splice(bestIndex, 1)[0],
        'Missing next join input',
      );
      const { estimatedRows } = estimateBoundJoin(result, next, keys);
      result = {
        kind: 'join',
        left: result,
        right: next,
        sources: result.sources | next.sources,
        estimatedRows: Math.max(0, estimatedRows),
        estimatedBytes: result.estimatedBytes === undefined && next.estimatedBytes === undefined
          ? undefined : estimateJoinOutputBytes('inner', result, next, estimatedRows),
      };
    }
    return result;
  }

  const strategy = inputs.length <= 8 ? 'cost' : 'greedy';
  const plan = strategy === 'cost' ? costBasedJoin(inputs, keys) : greedyJoin(inputs, keys);
  return { plan, strategy } as const;
}

export interface SelectPhysicalInput {
  source: PlanStep;
  filter: boolean;
  pushed: boolean;
  aggregate: boolean;
  keyCount: number;
  aggregateCount: number;
  groupingSets: bigint | undefined;
  having: boolean;
  windows: boolean;
  windowCount: number;
  columns: readonly string[];
  distinct: boolean;
  ordered: boolean;
  capacity: number;
  residual: boolean;
  subqueries: boolean;
  partitions: boolean;
  columnar: boolean;
  limit: number;
  offset: number;
}

export function planSelect(input: SelectPhysicalInput) {
  let plan = input.source;
  const wrap = (operator: string, detail?: string): PlanStep =>
    (plan = { operator, detail, inputs: [plan] });
  const filterStep = input.filter
    ? wrap('Filter', input.pushed ? 'scan predicate' : undefined) : undefined;
  const levels = input.groupingSets === undefined ? '' : `, ${input.groupingSets} grouping sets`;
  const aggregateStep = input.aggregate
    ? wrap('Aggregate', `${input.keyCount} keys, ${input.aggregateCount} aggregate expressions${levels}`)
    : undefined;
  const havingStep = input.having ? wrap('Having') : undefined;
  const windowStep = input.windows ? wrap('Window', `${input.windowCount} window functions`) : undefined;
  const projectStep = wrap('Project', input.columns.join(', '));
  const distinctStep = input.distinct ? wrap('Distinct') : undefined;
  const sortStep = input.ordered
    ? input.capacity === Infinity ? wrap('Sort') : wrap('TopN', `retain ${input.capacity}`)
    : undefined;
  const bounded = input.ordered && input.capacity <= 4096 && !input.aggregate &&
    !input.windows && !input.distinct && !input.residual && !input.subqueries;
  const limitStep = input.limit !== Infinity || input.offset
    ? wrap('Limit', `${input.limit}, offset ${input.offset}`) : undefined;
  return {
    plan, filterStep, aggregateStep, havingStep, windowStep, projectStep, distinctStep,
    sortStep, limitStep, partitionTopN: bounded && input.partitions, columnSort: bounded && input.columnar,
  };
}
