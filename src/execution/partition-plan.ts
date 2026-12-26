/** A scan may return the best candidates from each partition, in stable order.
 * Slots refer to the requested scan columns. The consumer still ranks globally.
 */
export interface PartitionTopN {
  readonly capacity: number;
  readonly keys: readonly {
    readonly slot: number;
    readonly direction: 1 | -1;
    readonly nullsFirst: boolean;
  }[];
}

export type PartitionPredicate =
  | { kind: 'compare'; slot: number; op: '=' | '!=' | '<' | '<=' | '>' | '>='; value: bigint }
  | { kind: 'boolean'; slot: number }
  | { kind: 'equal'; slot: number; value: string | boolean; negated: boolean }
  | { kind: 'null'; slot: number; negated: boolean }
  | { kind: 'truth'; child: PartitionPredicate; value: boolean; negated: boolean }
  | { kind: 'literal'; value: boolean }
  | { kind: 'not'; child: PartitionPredicate }
  | { kind: 'and' | 'or'; left: PartitionPredicate; right: PartitionPredicate };

export type PartitionIntegerExpression = {
  readonly type: 'integer' | 'bigint';
} & (
  | { kind: 'slot'; slot: number }
  | { kind: 'literal'; value: bigint }
  | {
      kind: 'binary'; op: '+' | '-' | '*';
      left: PartitionIntegerExpression; right: PartitionIntegerExpression;
    }
);

/** The local evaluator must handle an expression outside its integer range. */
export class PartitionExpressionFallback extends Error {
  readonly code = 'PARTITION_EXPRESSION_FALLBACK';
  constructor() {
    super('Partition expression is outside the integer range. Evaluate it locally.');
  }
}

export interface PartitionAggregation {
  readonly filter?: PartitionPredicate;
  readonly keys: readonly number[];
  readonly calls: readonly {
    readonly op: 'count' | 'sum' | 'avg';
    readonly slot: number | null;
    readonly filter?: PartitionPredicate;
    readonly expression?: PartitionIntegerExpression;
  }[];
}

export type PartitionValue = number | bigint | string | boolean | null;
export interface PartitionGroup {
  keys: PartitionValue[];
  states: { count: bigint; total: bigint; low: bigint; high: bigint }[];
}

export interface PartitionGroupSpill {
  add(key: string, keys: PartitionValue[], states: PartitionGroup['states']): void;
  finish(): void;
  rows(): Iterable<{ key: string; row: readonly unknown[]; states?: readonly object[] }>;
  close(): void;
}

export interface PartitionGroupSpillOptions {
  open(): PartitionGroupSpill;
  isMemoryLimit(error: unknown): boolean;
  releaseMemory(): void;
  force?: boolean;
}

/** Inputs arrive in source order. Prefix bounds preserve intermediate SUM overflow. */
export async function* mergePartitionGroups(
  plan: PartitionAggregation, width: number, parts: AsyncIterable<PartitionGroup>,
  checkSum: (value: bigint) => void, reserve: (keys: PartitionValue[]) => void,
  signal?: AbortSignal, spillOptions?: PartitionGroupSpillOptions,
): AsyncGenerator<PartitionValue[]> {
  const groups = new Map<string, PartitionGroup>();
  const createGroup = (keys: PartitionValue[]): PartitionGroup => ({
    keys, states: plan.calls.map(() => ({ count: 0n, total: 0n, low: 0n, high: 0n })),
  });
  function merge(group: PartitionGroup, part: PartitionGroup) {
    for (const [i, state] of part.states.entries()) {
      const current = group.states[i]!;
      if (plan.calls[i]!.op === 'sum') {
        checkSum(current.total + state.low);
        checkSum(current.total + state.high);
      }
      current.count += state.count;
      current.total += state.total;
    }
  }
  function output(group: PartitionGroup): PartitionValue[] {
    const row = Array<PartitionValue>(width).fill(null);
    plan.keys.forEach((slot, i) => { row[slot] = group.keys[i]!; });
    group.states.forEach(({ count, total }, i) => {
      const { op } = plan.calls[i]!;
      row.push(op === 'count' ? count : !count ? null : op === 'sum' ? total : Number(total) / Number(count));
    });
    return row;
  }
  let spill: PartitionGroupSpill | undefined;
  try {
    if (!plan.keys.length) {
      reserve([]);
      groups.set('[]', createGroup([]));
    }
    if (spillOptions?.force) {
      spill = spillOptions.open();
      for (const [key, group] of groups) spill.add(key, group.keys, group.states);
      groups.clear();
      spillOptions.releaseMemory();
    }
    for await (const part of parts) {
      signal?.throwIfAborted();
      const key = JSON.stringify(part.keys, (_, v) => typeof v === 'bigint' ? v.toString() : v);
      if (!spill) {
        let group = groups.get(key);
        if (!group) {
          try {
            reserve(part.keys);
          } catch (error) {
            if (!spillOptions?.isMemoryLimit(error)) throw error;
            spillOptions.releaseMemory();
            spill = spillOptions.open();
            // Existing totals have already passed their prefix checks.
            for (const [storedKey, stored] of groups) {
              spill.add(storedKey, stored.keys, stored.states.map(state => ({
                ...state, low: 0n, high: 0n,
              })));
            }
            groups.clear();
          }
          if (!spill) {
            group = createGroup(part.keys);
            groups.set(key, group);
          }
        }
        if (group) {
          merge(group, part);
          continue;
        }
      }
      if (!spill) throw new Error('Missing partition aggregate spill');
      spill.add(key, part.keys, part.states);
    }
    if (!spill) {
      for (const group of groups.values()) {
        signal?.throwIfAborted();
        yield output(group);
      }
      return;
    }
    spill.finish();
    let key: string | undefined;
    let group: PartitionGroup | undefined;
    for (const entry of spill.rows()) {
      signal?.throwIfAborted();
      if (entry.key !== key) {
        if (group) yield output(group);
        key = entry.key;
        group = createGroup([...entry.row] as PartitionValue[]);
      }
      if (!group || !entry.states) throw new Error('Invalid partition aggregate spill');
      merge(group, { keys: group.keys, states: [...entry.states] as PartitionGroup['states'] });
    }
    if (group) yield output(group);
  } finally {
    spill?.close();
  }
}

export type PartitionJoinMode = 'inner' | 'left' | 'right' | 'full' | 'semi' | 'anti';

export interface PartitionJoinInput {
  join(other: PartitionJoinInput, mode: PartitionJoinMode, signal?: AbortSignal):
    AsyncIterable<PartitionValue[]> | undefined;
}
