import type { ColumnarBatch, ColumnVector } from '../columnar.js';
import { forEachRow, type RowBatch as Batch } from '../batches.js';
import { cooperativeYield, cooperativeYieldDue, cooperativeYieldInterval,
  cooperativeYieldsEnabled } from '../cooperative.js';
import type { MemoryReservation as Reservation } from '../memory.js';
import { memoryEstimateBytes } from '../memory-estimates.js';
import { openAggregateSpill as openStore, type SpillRow as Stored } from './aggregate.js';
import { findSpillRuntime, type SpillPolicy } from './database.js';

export interface AggregateGroup<T, State extends object> {
  readonly row: readonly T[];
  readonly accumulators: State[];
}

export interface AggregateOperations<T, State extends object> {
  initial(row: readonly T[]): AggregateGroup<T, State>;
  empty(): AggregateGroup<T, State>;
  result(group: AggregateGroup<T, State>): readonly T[];
  accumulate(group: AggregateGroup<T, State>, row: readonly T[], memory?: Reservation<T>): void;
}

export interface AutomaticColumnInput<T, State extends object> {
  readonly batches: AsyncIterable<ColumnarBatch<T>>;
  key(vectors: readonly ColumnVector<T>[], index: number): string;
  scalarKey?(vectors: readonly ColumnVector<T>[], index: number): T;
  serializeScalarKey?(key: T): string;
  keep?(vectors: readonly ColumnVector<T>[], index: number): boolean;
  row(vectors: readonly ColumnVector<T>[], index: number): readonly T[];
  accumulate(group: AggregateGroup<T, State>, vectors: readonly ColumnVector<T>[],
    index: number, memory?: Reservation<T>): void;
}

export interface GroupPreparation<T> {
  readonly keys?: (row: readonly T[]) => Promise<void>;
  readonly aggregates?: (row: readonly T[]) => Promise<void>;
}

export interface GroupingSets {
  masks(): Iterable<bigint, unknown, unknown>;
}

export interface GroupPolicy<T, State extends object> {
  spill: SpillPolicy<T>;
  forceSpill(signal?: AbortSignal): boolean;
  isMemoryLimit(error: unknown): boolean;
  hashKey(value: T): T;
  keyPart(value: T): string;
  rowKey(row: readonly T[]): string;
  restore(states: readonly object[]): readonly State[];
  nullValue: T;
  mask(value: bigint): T;
  stringKey(value: string): T;
}

export function createGrouping<T, State extends object>(policy: GroupPolicy<T, State>) {
  type Row = readonly T[];
  type Evaluate = (row: Row) => T;
  type Group = AggregateGroup<T, State>;
  type GroupOperations = AggregateOperations<T, State>;
  type SpillPreparation = GroupPreparation<T>;
  type SpillRow = Stored<T>;
  type MemoryReservation = Reservation<T>;
  type RowBatch = Batch<Row>;
  const { hashKey, keyPart, rowKey, spill: storagePolicy } = policy;
  const workingMemory = (signal?: AbortSignal) => storagePolicy.workingMemory(signal);
  const openAggregateSpill = (signal?: AbortSignal) => openStore(storagePolicy, signal);
  const maxCompactGroupKeyColumns = 2;

  function requireValue<V>(value: V | undefined, message: string): V {
    if (value === undefined) throw storagePolicy.error('INTERNAL_ERROR', message);
    return value;
  }

  interface GroupingLevel {
    readonly mask: bigint;
    readonly members: ReadonlySet<number>;
    readonly positions: readonly number[];
    readonly omittedColumns: readonly number[];
    readonly groups: Map<string, Group & { readonly keys: Row }>;
  }

  function reserveGroup(
    memory: MemoryReservation | undefined,
    group: Group,
    key: T,
    keys?: Row,
  ): void {
    if (!memory) {
      return;
    }
    memory.row(
      group.row,
      memoryEstimateBytes.aggregateGroupRow +
        group.accumulators.length * memoryEstimateBytes.aggregateState,
    );
    memory.value(key, memoryEstimateBytes.hashEntryKey);
    if (keys) {
      memory.row(keys, 0);
    }
  }

  function prepareLevels(
    sets: GroupingSets,
    sourceSlots: readonly (number | undefined)[],
    visibleKeyCount: number,
    signal?: AbortSignal,
    memory?: MemoryReservation,
  ): GroupingLevel[] {
    const width = visibleKeyCount;
    const all = (1n << BigInt(width)) - 1n;
    const levels: GroupingLevel[] = [];
    for (const mask of sets.masks()) {
      signal?.throwIfAborted();
      memory?.adjust(
        memoryEstimateBytes.aggregateBase +
          memoryEstimateBytes.aggregateColumn * sourceSlots.length,
      );
      const positions: number[] = [];
      const omittedColumns: number[] = [];
      for (const [index, slot] of sourceSlots.entries()) {
        if (
          index >= width || (mask & (1n << BigInt(width - index - 1))) !== 0n
        ) {
          positions.push(index);
        } else if (slot !== undefined) {
          omittedColumns.push(slot);
        }
      }
      levels.push({
        positions,
        members: new Set(positions),
        omittedColumns,
        mask: all ^ mask,
        groups: new Map<string, Group & { readonly keys: Row }>(),
      });
    }
    return levels;
  }

  function groupingKey(positions: readonly number[], values: Row): string {
    const [first, second] = positions;
    if (first === undefined) {
      return '';
    }
    if (second === undefined) {
      return keyPart(requireValue(values[first], 'Missing grouping value'));
    }
    return rowKey(positions.map((index) =>
      requireValue(values[index], 'Missing grouping value')));
  }

  function groupingRow(row: Row, omitted: readonly number[]): Row {
    if (!omitted.length) {
      return row;
    }
    const fields = [...row];
    for (const index of omitted) {
      fields[index] = policy.nullValue;
    }
    return fields;
  }

  async function* executeSpilledGroups(
    input: AsyncIterable<Row, unknown, unknown>,
    operations: Pick<GroupOperations, 'accumulate'>,
    entries: (row: Row) => Iterable<SpillRow, void, unknown>,
    initial: (entry: SpillRow) => Group,
    result: (group: Group, entry: Pick<SpillRow, 'values' | 'level'>) => Row,
    signal?: AbortSignal,
    preparation?: SpillPreparation,
  ): AsyncGenerator<Row, void, unknown> {
    const spill = openAggregateSpill(signal);
    const memory = workingMemory(signal)?.reserve('Aggregate');
    let work = 0;
    try {
      for await (const row of input) {
        if (cooperativeYieldDue(signal, ++work)) {
          await cooperativeYield(signal);
        }
        if (preparation?.keys) {
          await preparation.keys(row);
        }
        for (const entry of entries(row)) {
          spill.add(entry.key, entry.row, entry.values, entry.level);
        }
      }
      yield* readSpilledGroups(spill, operations, initial, result, memory,
        signal, preparation);
    } finally {
      memory?.release();
      spill.close();
    }
  }

  async function* readSpilledGroups(
    spill: ReturnType<typeof openAggregateSpill>,
    operations: Pick<GroupOperations, 'accumulate'>,
    initial: (entry: SpillRow) => Group,
    result: (group: Group, entry: Pick<SpillRow, 'values' | 'level'>) => Row,
    memory: MemoryReservation | undefined,
    signal?: AbortSignal,
    preparation?: SpillPreparation,
  ): AsyncGenerator<Row, void, unknown> {
    let work = 0;
    spill.finish();
    let current: {
      key: string;
      group: Group;
      values?: Row;
      level?: number;
    } | undefined;
    for (const entry of spill.rows()) {
      if (cooperativeYieldDue(signal, ++work)) {
        await cooperativeYield(signal);
      }
      if (!current || current.key !== entry.key) {
        if (current) {
          yield result(current.group, current);
        }
        memory?.release();
        const group = initial(entry);
        if (entry.states) {
          group.accumulators.splice(0, group.accumulators.length,
            ...policy.restore(entry.states));
        }
        reserveGroup(memory, group, policy.stringKey(entry.key), entry.values);
        current = {
          key: entry.key, group,
          ...(entry.values !== undefined && { values: entry.values }),
          ...(entry.level !== undefined && { level: entry.level }),
        };
      }
      if (!entry.states && preparation?.aggregates) {
        await preparation.aggregates(entry.row);
      }
      if (!entry.states) {
        operations.accumulate(current.group, entry.row, memory);
      }
    }
    if (current) {
      yield result(current.group, current);
    }
  }

  async function* executeGroupingSets(
    sourceSlots: readonly (number | undefined)[],
    visibleKeyCount: number,
    sets: GroupingSets,
    keys: readonly Evaluate[],
    { initial, result, accumulate }: GroupOperations,
    input: AsyncIterable<Row, unknown, unknown>,
    signal?: AbortSignal,
    preparation?: SpillPreparation,
  ): AsyncGenerator<Row, void, unknown> {
    if (policy.forceSpill(signal)) {
      const levelMemory = workingMemory(signal)?.reserve('Aggregate levels');
      let levels: GroupingLevel[] | undefined;
      function* entries(row: Row): Generator<SpillRow, void, unknown> {
        levels ??= prepareLevels(
          sets, sourceSlots, visibleKeyCount, signal, levelMemory,
        );
        const values = keys.map((evaluate) => evaluate(row));
        for (const [index, level] of levels.entries()) {
          yield {
            key: String(index).padStart(10, '0') + ':' +
              groupingKey(level.positions, values),
            row, values, level: index,
          };
        }
      }
      const levelFor = (index: number | undefined) => requireValue(
        levels?.[requireValue(index, 'Missing grouping level')],
        'Missing grouping level',
      );
      try {
        yield* executeSpilledGroups(
          input, { accumulate }, entries,
          (entry) => initial(
            groupingRow(entry.row, levelFor(entry.level).omittedColumns),
          ),
          (group, entry) => {
            const level = levelFor(entry.level);
            const values = requireValue(entry.values, 'Missing grouping values');
            return [
              ...result(group),
              ...values.map((value, index) =>
                level.members.has(index) ? value : policy.nullValue),
              policy.mask(level.mask),
            ];
          },
          signal, preparation,
        );
      } finally {
        levelMemory?.release();
      }
      return;
    }
    const memory = workingMemory(signal)?.reserve('Aggregate');
    try {
      let levels: GroupingLevel[] = [];
      let count = 0;
      for await (const row of input) {
        if (signal && ++count % cooperativeYieldInterval === 0) {
          if (cooperativeYieldsEnabled(signal)) {
            await cooperativeYield(signal);
          }
        } else {
          signal?.throwIfAborted();
        }
        if (!levels.length) {
          levels = prepareLevels(
            sets, sourceSlots, visibleKeyCount, signal, memory,
          );
        }
        const values = keys.map((evaluate) => evaluate(row));
        for (const level of levels) {
          const key = groupingKey(level.positions, values);
          let group = level.groups.get(key);
          if (!group) {
            group = {
              ...initial(groupingRow(row, level.omittedColumns)),
              keys: values.map((value, index) =>
                level.members.has(index) ? value : policy.nullValue,
              ),
            };
            reserveGroup(memory, group, policy.stringKey(key), group.keys);
            level.groups.set(key, group);
          }
          accumulate(group, row, memory);
        }
      }
      for (const level of levels) {
        for (const group of level.groups.values()) {
          signal?.throwIfAborted();
          yield [...result(group), ...group.keys, policy.mask(level.mask)];
        }
      }
    } finally {
      memory?.release();
    }
  }

  function executeSpilledRows(
    keys: readonly Evaluate[],
    { initial, result, accumulate }: GroupOperations,
    input: AsyncIterable<Row, unknown, unknown>,
    signal?: AbortSignal,
    preparation?: SpillPreparation,
  ) {
    function* entries(row: Row): Generator<SpillRow, void, unknown> {
      yield { key: rowKey(keys.map((evaluate) => evaluate(row))), row };
    }
    return executeSpilledGroups(
      input, { accumulate }, entries,
      (entry) => initial(entry.row), (group) => result(group),
      signal, preparation,
    );
  }

  async function* executeRowAggregates(
    keys: readonly Evaluate[],
    { empty, initial, result, accumulate }: GroupOperations,
    input: AsyncIterable<Row, unknown, unknown>,
    signal?: AbortSignal,
    batches?: AsyncIterable<RowBatch, unknown, unknown>,
    stringKeys?: readonly boolean[],
    preparation?: SpillPreparation,
  ): AsyncGenerator<Row, void, unknown> {
    if (keys.length && policy.forceSpill(signal)) {
      yield* executeSpilledRows(
        keys, { empty, initial, result, accumulate }, input, signal, preparation,
      );
      return;
    }
    const groups = new Map<T, Group>();
    const pairs =
      keys.length === maxCompactGroupKeyColumns
        ? new Map<T, Map<T, Group>>()
        : undefined;
    const pairedOrder: Group[] = [];
    const multiple =
      keys.length > maxCompactGroupKeyColumns
        ? new Array<T>(keys.length)
        : undefined;
    const single = keys.length === 1;
    const ungrouped = !keys.length ? empty() : undefined;
    const memory = workingMemory(signal)?.reserve('Aggregate');
    const [first, second] = keys;
    const pairKeys = pairs && {
      index: pairs,
      leading: requireValue(first, 'Missing first grouping key'),
      trailing: requireValue(second, 'Missing second grouping key'),
      leadingString: stringKeys?.[0],
      trailingString: stringKeys?.[1],
    };
    const singleKey = single
      ? requireValue(first, 'Missing grouping key')
      : undefined;
    const singleString = stringKeys?.[0];
    let previousValue: T;
    let previousGroup: Group | undefined;
    const add = (row: Row) => {
      signal?.throwIfAborted();
      if (ungrouped) {
        accumulate(ungrouped, row, memory);
        return;
      }
      let index = groups;
      let key: T;
      if (pairKeys) {
        const leadingValue = pairKeys.leading(row);
        const value = pairKeys.leadingString
          ? leadingValue
          : hashKey(leadingValue);
        const level = pairKeys.index.get(value);
        if (level) {
          index = level;
        } else {
          memory?.value(value, memoryEstimateBytes.aggregateValue);
          pairKeys.index.set(value, (index = new Map<T, Group>()));
        }
        const trailingValue = pairKeys.trailing(row);
        key = pairKeys.trailingString
          ? trailingValue
          : hashKey(trailingValue);
      } else if (multiple) {
        let repeated = previousGroup !== undefined;
        let slot = 0;
        for (const evaluate of keys) {
          const value = evaluate(row);
          repeated &&= value === multiple[slot];
          multiple[slot++] = value;
        }
        if (repeated && previousGroup) {
          accumulate(previousGroup, row, memory);
          return;
        }
        key = policy.stringKey(rowKey(multiple));
      } else {
        const evaluate = requireValue(singleKey, 'Missing grouping key');
        const value = evaluate(row);
        if (previousGroup && previousValue === value) {
          accumulate(previousGroup, row, memory);
          return;
        }
        previousValue = value;
        key = singleString ? value : hashKey(value);
      }
      let group = index.get(key);
      if (!group) {
        group = initial(row);
        reserveGroup(memory, group, key);
        index.set(key, group);
        if (pairKeys) {
          pairedOrder.push(group);
        }
      }
      if (single || multiple) {
        previousGroup = group;
      }
      accumulate(group, row, memory);
    };
    try {
      if (ungrouped) {
        reserveGroup(memory, ungrouped, policy.stringKey(''));
        groups.set(policy.stringKey(''), ungrouped);
      }
      await forEachRow(() => input, batches, add, signal);
      for (const group of pairKeys ? pairedOrder : groups.values()) {
        signal?.throwIfAborted();
        yield result(group);
      }
    } finally {
      memory?.release();
    }
  }
  async function* executeAutomaticGroups(
    keys: readonly Evaluate[],
    operations: GroupOperations,
    input: AsyncIterable<Row, unknown, unknown>,
    signal?: AbortSignal,
    batches?: AsyncIterable<RowBatch, unknown, unknown>,
    preparation?: SpillPreparation,
    columns?: AutomaticColumnInput<T, State>,
  ): AsyncGenerator<Row, void, unknown> {
    const groups = new Map<string | T, Group>();
    const memory = workingMemory(signal)?.reserve('Aggregate');
    const storage: { spill?: ReturnType<typeof openAggregateSpill> } = {};
    const scalar = Boolean(columns?.scalarKey && columns.serializeScalarKey);
    const spillKey = (key: string | T) => scalar
      ? columns!.serializeScalarKey!(key as T) : key as string;
    const add = (
      key: string | T, readRow: () => Row,
      accumulate: (group: Group, memory?: MemoryReservation) => void,
    ) => {
      signal?.throwIfAborted();
      if (!storage.spill) {
        let group = groups.get(key);
        if (!group) {
          group = operations.initial(readRow());
          try {
            reserveGroup(memory, group, scalar ? key as T : policy.stringKey(key as string));
          } catch (error) {
            if (!policy.isMemoryLimit(error) ||
                !findSpillRuntime()) {
              throw error;
            }
            memory?.release();
            storage.spill = openAggregateSpill(signal);
            for (const [storedKey, stored] of groups) {
              storage.spill.add(spillKey(storedKey), stored.row, undefined, undefined,
                stored.accumulators);
            }
            groups.clear();
          }
          if (!storage.spill) {
            groups.set(key, group);
          }
        }
        if (!storage.spill) {
          accumulate(group, memory);
          return;
        }
      }
      storage.spill.add(spillKey(key), readRow());
    };
    try {
      if (columns) {
        let work = 0;
        for await (const { vectors, rowCount } of columns.batches) {
          for (let index = 0; index < rowCount; index++) {
            if (cooperativeYieldDue(signal, ++work)) await cooperativeYield(signal);
            if (columns.keep && !columns.keep(vectors, index)) continue;
            add(scalar ? columns.scalarKey!(vectors, index) : columns.key(vectors, index),
              () => columns.row(vectors, index),
              (group, memory) => columns.accumulate(group, vectors, index, memory));
          }
        }
      } else {
        await forEachRow(() => input, batches, (row) => {
          add(rowKey(keys.map((evaluate) => evaluate(row))), () => row,
            (group, memory) => operations.accumulate(group, row, memory));
        }, signal);
      }
      if (storage.spill) {
        yield* readSpilledGroups(storage.spill, operations,
          (entry) => operations.initial(entry.row), operations.result,
          memory, signal, preparation);
      } else {
        for (const group of groups.values()) {
          signal?.throwIfAborted();
          yield operations.result(group);
        }
      }
    } finally {
      memory?.release();
      storage.spill?.close();
    }
  }


  return { executeRowAggregates, executeGroupingSets, executeAutomaticGroups };
}
