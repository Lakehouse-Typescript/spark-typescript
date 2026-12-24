import type { ColumnarBatch, ColumnVector as Vector } from './columnar.js';
import type { ColumnCursor } from './selection.js';
import { cooperativeYield, cooperativeYieldDue } from './cooperative.js';
import type { MemoryReservation as Reservation } from './memory.js';
import { memoryEstimateBytes } from './memory-estimates.js';

export interface ColumnGroupingPolicy<T, Column, Type> {
  hashKey(value: T): T;
  rowKey(row: readonly T[]): T;
  nullValue: T;
  emptyKey: T;
  directColumn(column: Column): boolean;
  directType(type: Type | undefined): boolean;
  bigintType?(type: Type | undefined): boolean;
  estimatedDistinct(column: Column): number;
  reserveGroup(memory: Reservation<T> | undefined, group: object, key: T): void;
  requireValue<V>(value: V | undefined, message: string): V;
}

export function createColumnGrouping<T, Column, Type>(policy: ColumnGroupingPolicy<T, Column, Type>) {
  type Row = readonly T[];
  type ColumnVector = Vector<T>;
  type MemoryReservation = Reservation<T>;
  type Evaluate = (row: Row) => T;
  const { hashKey, rowKey, requireValue, reserveGroup, estimatedDistinct } = policy;
  const maxCompactGroupKeyColumns = 2;

  // Accumulator state may itself be a Map. Only internal nodes use this class.
  class ExpressionGroupIndex<Group extends object>
    extends Map<T, Group | ExpressionGroupIndex<Group>> {}

  function expressionKey(value: T, type: Type | undefined): T {
    if (policy.bigintType?.(type)) {
      if (value === null || typeof value === 'bigint') return value;
      if (typeof value === 'number' && Number.isSafeInteger(value)) {
        return BigInt(value) as T;
      }
      const key = hashKey(value);
      return typeof key === 'number' && Number.isSafeInteger(key)
        ? BigInt(key) as T : key;
    }
    return policy.directType(type) ? value : hashKey(value);
  }

  function expressionGroupIndex<Group extends object>(
    index: ExpressionGroupIndex<Group>,
    key: T,
    memory?: MemoryReservation,
  ): ExpressionGroupIndex<Group> {
    const entry = index.get(key);
    if (entry instanceof ExpressionGroupIndex) {
      return entry;
    }
    const next: ExpressionGroupIndex<Group> = new ExpressionGroupIndex<Group>();
    memory?.value(key, memoryEstimateBytes.hashEntryKey);
    memory?.adjust(memoryEstimateBytes.container);
    index.set(key, next);
    return next;
  }

  function expressionLeafGroup<Group extends object>(
    index: ExpressionGroupIndex<Group>,
    key: T,
    example: Row,
    create: (example: Row) => Group,
    groups: Group[],
    memory?: MemoryReservation,
    prepareExample?: () => void,
  ): Group {
    const entry = index.get(key);
    if (entry && !(entry instanceof ExpressionGroupIndex)) {
      return entry;
    }
    prepareExample?.();
    const group = create(example.slice());
    reserveGroup(memory, group, key);
    index.set(key, group);
    groups.push(group);
    return group;
  }

  function expressionGroupAt<Group extends object>(
    root: ExpressionGroupIndex<Group>,
    values: readonly T[],
    keyTypes: readonly Type[] | undefined,
    example: Row,
    create: (example: Row) => Group,
    groups: Group[],
    memory?: MemoryReservation,
    prepareExample?: () => void,
  ): Group {
    let index = root;
    for (let position = 0; position < values.length - 1; position++) {
      const value = requireValue(values[position], 'Missing aggregate group key');
      index = expressionGroupIndex(
        index,
        expressionKey(value, keyTypes?.[position]),
        memory,
      );
    }
    const position = values.length - 1;
    const value = requireValue(values[position], 'Missing aggregate group key');
    return expressionLeafGroup(
      index,
      expressionKey(value, keyTypes?.[position]),
      example,
      create,
      groups,
      memory,
      prepareExample,
    );
  }

  type KeyReader = (row: number) => T;
  type BindKey = (vectors: readonly ColumnVector[]) => KeyReader;
  type BoundAddRow<Group extends object> = (group: Group, row: number) => void;
  type BindAddRows<Group extends object> = (
    vectors: readonly ColumnVector[],
  ) => BoundAddRow<Group>;
  type BoundAddBatch<Group extends object> = (
    group: Group,
    rowCount: number,
  ) => void;
  type BindAddBatches<Group extends object> = (
    vectors: readonly ColumnVector[],
  ) => BoundAddBatch<Group>;

  function keyReader(
    index: number,
    columns: readonly Column[],
  ): BindKey {
    const column = requireValue(columns[index], 'Missing grouping column');
    return (vectors) => {
      const vector = requireValue(vectors[index], 'Missing grouping vector');
      return policy.directColumn(column)
        ? (row) => vector.get(row)
        : (row) => hashKey(vector.get(row));
    };
  }

  function groupKeyReader(
    indices: readonly number[],
    columns: readonly Column[],
  ): BindKey {
    if (indices.length <= maxCompactGroupKeyColumns) {
      const last = indices.at(-1);
      return last === undefined ? () => () => policy.emptyKey : keyReader(last, columns);
    }
    return (vectors) => {
      const keys = indices.map((index) =>
        requireValue(vectors[index], 'Missing grouping vector'),
      );
      return (row) => rowKey(keys.map((vector) => vector.get(row)));
    };
  }

  function groupIndex<Group extends object>(
    leadingKey: KeyReader | undefined,
    row: number,
    byKey: Map<T, Group>,
    pairs: Map<T, Map<T, Group>>,
    memory?: MemoryReservation,
  ): Map<T, Group> {
    if (!leadingKey) {
      return byKey;
    }
    const key = leadingKey(row);
    let pair = pairs.get(key);
    if (!pair) {
      pair = new Map();
      memory?.value(key, memoryEstimateBytes.hashEntryKey);
      memory?.adjust(memoryEstimateBytes.container);
      pairs.set(key, pair);
    }
    return pair;
  }

  function addUngroupedGroup<Group extends object>(
    columns: readonly Column[],
    create: (example: Row) => Group,
    memory: MemoryReservation | undefined,
    groups: Group[],
  ): Group {
    const group = create(columns.map(() => policy.nullValue));
    reserveGroup(memory, group, policy.emptyKey);
    groups.push(group);
    return group;
  }

  function groupColumnBatches<Group extends object>(
    indices: readonly number[],
    columns: readonly Column[],
    create: (example: Row) => Group,
    add: (
      group: Group,
      vectors: readonly ColumnVector[],
      row: number,
      memory?: MemoryReservation,
    ) => void,
    addBatchRows?: (group: Group, rows: number) => void,
    bindBatch?: BindAddRows<Group>,
    bindUngroupedBatch?: BindAddBatches<Group>,
    exampleSlots?: readonly number[],
  ) {
    const [first, second] = indices;
    let leadingIndex: number | undefined;
    if (
      first !== undefined &&
      second !== undefined &&
      indices.length === maxCompactGroupKeyColumns
    ) {
      const left = requireValue(columns[first], 'Missing first group column');
      const right = requireValue(
        columns[second],
        'Missing second group column',
      );
      if (estimatedDistinct(left) > estimatedDistinct(right)) {
        indices = [second, first];
        leadingIndex = second;
      } else {
        leadingIndex = first;
      }
    }
    const groupKey = groupKeyReader(indices, columns);
    const leadingKey =
      leadingIndex === undefined ? undefined : keyReader(leadingIndex, columns);
    return async (
      input: AsyncIterable<ColumnarBatch<T>, unknown, unknown>,
      signal?: AbortSignal,
      maximumGroups = Infinity,
      memory?: MemoryReservation,
    ): Promise<Group[] | undefined> => {
      const groups: Group[] = [];
      const byKey = new Map<T, Group>();
      const pairs = new Map<T, Map<T, Group>>();
      const ungrouped = indices.length
        ? undefined
        : addUngroupedGroup(columns, create, memory, groups);
      let processed = 0;
      for await (const { rowCount, vectors } of input) {
        signal?.throwIfAborted();
        if (rowCount === 0) {
          continue;
        }
        if (ungrouped) {
          addBatchRows?.(ungrouped, rowCount);
        }
        const readKey = groupKey(vectors);
        const readLeadingKey = leadingKey?.(vectors);
        const addBatch = !signal && ungrouped
          ? bindUngroupedBatch?.(vectors)
          : undefined;
        if (ungrouped && addBatch) {
          addBatch(ungrouped, rowCount);
          continue;
        }
        const boundAddRow = bindBatch?.(vectors);
        const addToGroup = (row: number): boolean => {
          if (ungrouped) {
            if (boundAddRow) {
              boundAddRow(ungrouped, row);
            } else {
              add(ungrouped, vectors, row, memory);
            }
            return true;
          }
          const index = groupIndex(readLeadingKey, row, byKey, pairs, memory);
          const key = readKey(row);
          let group = index.get(key);
          if (!group) {
            if (groups.length >= maximumGroups) {
              return false;
            }
            const example = exampleSlots
              ? columns.map(() => policy.nullValue)
              : vectors.map((vector) => vector.get(row));
            if (exampleSlots) {
              for (const slot of exampleSlots) {
                example[slot] = requireValue(vectors[slot], 'Missing example vector').get(row);
              }
            }
            group = create(example);
            reserveGroup(memory, group, key);
            index.set(key, group);
            groups.push(group);
          }
          if (boundAddRow) {
            boundAddRow(group, row);
          } else {
            add(group, vectors, row, memory);
          }
          return true;
        };
        if (!signal) {
          for (let row = 0; row < rowCount; row++) {
            if (!addToGroup(row)) {
              return;
            }
          }
          continue;
        }
        for (let row = 0; row < rowCount; row++) {
          if (cooperativeYieldDue(signal, ++processed)) {
            await cooperativeYield(signal);
          }
          if (!addToGroup(row)) {
            return;
          }
        }
      }
      signal?.throwIfAborted();
      return groups;
    };
  }

  function groupExpressionColumnBatches<Group extends object>(
    keys: readonly Evaluate[],
    columns: readonly Column[],
    create: (example: Row) => Group,
    add: (
      group: Group,
      vectors: readonly ColumnVector[],
      row: number,
      memory?: MemoryReservation,
    ) => void,
    keySlots?: readonly number[] | undefined,
    keyTypes?: readonly Type[],
    columnKeys?: readonly ((cursor: ColumnCursor<T>) => T)[],
    keep?: (cursor: ColumnCursor<T>) => boolean,
  ) {
    return async (
      input: AsyncIterable<ColumnarBatch<T>, unknown, unknown>,
      signal?: AbortSignal,
      memory?: MemoryReservation,
    ): Promise<Group[]> => {
      const groups: Group[] = [];
      const byKey: ExpressionGroupIndex<Group> = new ExpressionGroupIndex<Group>();
      const example = new Array<T>(columns.length).fill(policy.nullValue);
      const values = new Array<T>(keys.length);
      const readSlots = keySlots ?? columns.map((_column, index) => index);
      let processed = 0;
      for await (const { rowCount, vectors } of input) {
        const keyVectors = columnKeys ? vectors.map(vector => {
          let previous = -1;
          let value: T;
          return {
            get(index: number) {
              if (index !== previous) {
                value = vector.get(index);
                previous = index;
              }
              return value;
            },
          };
        }) : vectors;
        const cursor = { vectors: keyVectors, index: 0 };
        let currentRow = 0;
        const prepareExample = () => {
          for (const column of readSlots) {
            example[column] = requireValue(
              keyVectors[column], 'Missing aggregate column vector',
            ).get(currentRow);
          }
        };
        for (let row = 0; row < rowCount; row++) {
          if (cooperativeYieldDue(signal, ++processed)) {
            await cooperativeYield(signal);
          }
          currentRow = row;
          cursor.index = row;
          if (keep && !keep(cursor)) continue;
          if (columnKeys) {
            for (let i = 0; i < columnKeys.length; i++) values[i] = columnKeys[i]!(cursor);
          } else {
            prepareExample();
            for (let i = 0; i < keys.length; i++) values[i] = keys[i]!(example);
          }
          let group: Group | undefined;
          if (values.length) {
            group = expressionGroupAt(
              byKey,
              values,
              keyTypes,
              example,
              create,
              groups,
              memory,
              columnKeys ? prepareExample : undefined,
            );
          } else if (!groups.length) {
            group = create(example.slice());
            reserveGroup(memory, group, policy.emptyKey);
            groups.push(group);
          } else {
            group = groups[0];
          }
          add(
            requireValue(group, 'Missing expression aggregate group'),
            vectors,
            row,
            memory,
          );
        }
      }
      signal?.throwIfAborted();
      return groups;
    };
  }

  return { groupColumnBatches, groupExpressionColumnBatches };
}

/** Accumulate exact coefficients, promoting individual totals when safe integers overflow. */
export function sumExactColumns(
  rowCount: number,
  bound: readonly ((row: number) => number | bigint | null)[],
  emit: (index: number, amount: number | bigint, count: number) => void,
): void {
  const width = bound.length;
  const small = new Float64Array(width);
  const big = new Array<bigint | undefined>(width);
  const counts = new Float64Array(width);
  for (let row = 0; row < rowCount; row++) {
    for (let index = 0; index < width; index++) {
      const value = bound[index]!(row);
      if (value === null) continue;
      counts[index] = counts[index]! + 1;
      const exact = big[index];
      if (exact !== undefined) {
        big[index] = exact + BigInt(value);
        continue;
      }
      const previous = small[index]!;
      if (typeof value === 'number' && Number.isSafeInteger(previous + value)) {
        small[index] = previous + value;
      } else {
        big[index] = BigInt(previous) + BigInt(value);
      }
    }
  }
  for (let index = 0; index < width; index++) {
    if (counts[index]) emit(index, big[index] ?? small[index]!, counts[index]!);
  }
}
