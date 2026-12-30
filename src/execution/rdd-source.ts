import { adaptiveShuffleReads } from './adaptive-shuffle.js';
import { serialize } from 'node:v8';
import { INTERNAL_FACTORY_TOKEN } from '../internal.js';
import type { RDD } from '../rdd.js';
import { TaskContext } from '../execution.js';
import { invalidArgument } from '../errors.js';
import { getRemoteTaskDescriptor, remoteFunctionCapture } from '../remote.js';
import type { ColumnarBatch } from './columnar.js';
import { memoryEstimateBytes } from './memory-estimates.js';
import type {
  PartitionJoinInput, PartitionJoinMode, PartitionAggregation, PartitionGroup,
  PartitionValue, PartitionTopN, PartitionPredicate, PartitionIntegerExpression,
} from './partition-plan.js';
import { PartitionExpressionFallback } from './partition-plan.js';

export const defaultBatchSize = 4_096;

export interface RddColumn {
  readonly name: string;
  readonly type: string;
  readonly nullable?: boolean | undefined;
}

interface CountRequest {
  readonly where?: unknown;
  readonly signal?: AbortSignal | undefined;
}

interface ScanRequest extends CountRequest {
  readonly columns: readonly RddColumn[];
  readonly partitionTopN?: PartitionTopN;
  readonly telemetry?: unknown;
}

export interface RddTableProvider<Value, Column extends RddColumn> {
  readonly columns: readonly Column[];
  readonly estimatedRows?: number | undefined;
  readonly estimatedColumnBytes?: readonly number[] | undefined;
  readonly supportsPartitionTopN: true;
  readonly supportsPartitionFilter: true;
  joinInput(request: ScanRequest, keys: readonly number[]): PartitionJoinInput | undefined;
  aggregatePartitions(request: ScanRequest, plan: PartitionAggregation): AsyncIterable<PartitionGroup> | undefined;
  countRows(request: CountRequest): Promise<bigint>;
  scan(request: ScanRequest): AsyncGenerator<ColumnarBatch<Value | bigint>, void, unknown>;
}

export function identifierKey(value: string): string {
  return value.toLocaleLowerCase('en-US');
}

/** An RDD-backed scan provider shared by the SQL frontends. */
export function rddTableProvider<Row extends readonly unknown[], Column extends RddColumn>(
  rows: RDD<Row>, schema: readonly Column[],
): RddTableProvider<Row[number], Column> {
  if (!schema.length) throw invalidArgument('DataFrame schema must contain at least one column');
  const columns = schema.map(column => ({ ...column }));
  const positions = new Map(
    columns.map((column, index) => [identifierKey(column.name), index]),
  );
  if (positions.size !== columns.length || columns.some(({ name: columnName }) =>
    columnName.trim().length === 0)) {
    throw invalidArgument('DataFrame column names must be non-empty and unique');
  }

  const estimatedRows = rows._knownRowCount(INTERNAL_FACTORY_TOKEN);
  let measured = false;
  let columnBytes: readonly number[] | undefined;
  return {
    columns,
    ...(estimatedRows === undefined ? {} : { estimatedRows }),
    get estimatedColumnBytes() {
      if (!measured) {
        measured = true;
        const partitions = rows._residentPartitions(INTERNAL_FACTORY_TOKEN);
        if (partitions) columnBytes = residentColumnBytes(partitions, columns.length);
      }
      return columnBytes;
    },
    supportsPartitionTopN: true,
    supportsPartitionFilter: true,
    async countRows(request: CountRequest) {
      if (request.where) throw invalidArgument('RDD counts require an unfiltered scan');
      return countValidatedRows(rows, columns, request.signal);
    },
    joinInput(request, keys) {
      if (!rows.context.isRemote || request.where || request.telemetry || !keys.length) return;
      const slots = request.columns.map(column => positions.get(identifierKey(column.name)) ?? -1);
      const types = slots.map(slot => columns[slot]?.type ?? '');
      if (types.some(type => !['integer', 'bigint', 'boolean', 'string'].includes(type)) ||
          keys.some(key => !types[key])) return;
      return joinInput({ rows: rows as RDD<readonly unknown[]>, columns, slots, keys, types });
    },
    aggregatePartitions(request, plan) {
      if (request.where || request.telemetry) return;
      const slots = request.columns.map(column => positions.get(identifierKey(column.name)) ?? -1);
      const predicate = plan.filter && mapPartitionPredicate(plan.filter, slot => slots[slot] ?? -1, columns);
      if (plan.filter && !predicate) return;
      const keys = plan.keys.map(slot => slots[slot] ?? -1);
      const calls: PartitionAggregation['calls'][number][] = [];
      for (const { op, slot, filter, expression } of plan.calls) {
        const mapped = filter && mapPartitionPredicate(filter, slot => slots[slot] ?? -1, columns);
        if (filter && !mapped) return;
        const mappedExpression = expression &&
          mapPartitionIntegerExpression(expression, slot => slots[slot] ?? -1, columns);
        if (expression && !mappedExpression) return;
        calls.push({
          op, slot: slot === null ? null : slots[slot] ?? -1,
          ...(mapped && { filter: mapped }),
          ...(mappedExpression && { expression: mappedExpression }),
        });
      }
      if (keys.some(slot => !['integer', 'bigint', 'boolean', 'string'].includes(columns[slot]?.type ?? '')) ||
          calls.some(({ op, slot, expression }) => expression ? slot !== null :
            slot === null ? op !== 'count' :
            !columns[slot] || (op !== 'count' && !['integer', 'bigint'].includes(columns[slot]!.type)))) return;
      return partialGroups(rows, columns, { keys, calls, ...(predicate && { filter: predicate }) }, request.signal);
    },
    async *scan(request: ScanRequest): AsyncGenerator<ColumnarBatch<Row[number] | bigint>, void, unknown> {
      const projection = request.columns.map((column) => {
        const position = positions.get(identifierKey(column.name));
        if (position === undefined) {
          throw invalidArgument(`Unknown DataFrame column ${column.name}`);
        }
        return position;
      });
      const { context } = rows;
      const types = columns.map(({ type }) => type);
      const top = request.partitionTopN;
      if (top && !request.where && !request.telemetry &&
          top.keys.every(({ slot }) => {
            const type = types[projection[slot] ?? -1];
            return type === 'integer' || type === 'bigint' || type === 'boolean';
          })) {
        const candidates = await orderedCandidates(rows, columns, projection, top, request.signal);
        if (candidates.length) {
          yield makeBatch(candidates, projection.map((_, i) => i), projection.map(slot => types[slot]!));
        }
        return;
      }
      for await (const partition of context.iteratePartitionBatches(
        rows,
        request.signal === undefined ? {} : { signal: request.signal },
        undefined,
        context.defaultParallelism,
      )) {
        for (let start = 0; start < partition.length; start += defaultBatchSize) {
          const batchRows = rows._separateFromCache(partition.slice(start, start + defaultBatchSize));
          for (const row of batchRows) validateDataFrameRow(row, columns);
          yield makeBatch(batchRows, projection, types);
        }
      }
    },
  };
}

function mapPartitionIntegerExpression(
  expression: PartitionIntegerExpression, slot: (index: number) => number,
  columns: readonly RddColumn[],
): PartitionIntegerExpression | undefined {
  switch (expression.kind) {
    case 'literal': return expression;
    case 'slot': {
      const index = slot(expression.slot);
      return columns[index]?.type === expression.type ? { ...expression, slot: index } : undefined;
    }
    case 'binary': {
      const left = mapPartitionIntegerExpression(expression.left, slot, columns);
      const right = mapPartitionIntegerExpression(expression.right, slot, columns);
      return left && right && { ...expression, left, right };
    }
  }
}

function mapPartitionPredicate(
  predicate: PartitionPredicate, slot: (index: number) => number,
  columns: readonly RddColumn[],
): PartitionPredicate | undefined {
  switch (predicate.kind) {
    case 'literal': return predicate;
    case 'not': {
      const child = mapPartitionPredicate(predicate.child, slot, columns);
      return child && { kind: 'not', child };
    }
    case 'truth': {
      const child = mapPartitionPredicate(predicate.child, slot, columns);
      return child && { ...predicate, child };
    }
    case 'and':
    case 'or': {
      const left = mapPartitionPredicate(predicate.left, slot, columns);
      const right = mapPartitionPredicate(predicate.right, slot, columns);
      return left && right && { kind: predicate.kind, left, right };
    }
    default: {
      const index = slot(predicate.slot);
      const type = columns[index]?.type;
      if (!type || (predicate.kind === 'boolean' && type !== 'boolean') ||
          (predicate.kind === 'equal' && type !== typeof predicate.value) ||
          (predicate.kind === 'compare' && type !== 'integer' && type !== 'bigint')) return;
      return { ...predicate, slot: index };
    }
  }
}

/** Measure primitive resident values without starting a Spark job. */
function residentColumnBytes(
  partitions: readonly (readonly (readonly unknown[])[])[], width: number,
): readonly number[] | undefined {
  const sizes = Array<number>(width).fill(0);
  for (const partition of partitions) {
    for (const row of partition) {
      if (row.length !== width) return;
      for (let slot = 0; slot < width; slot++) {
        const value = row[slot];
        let bytes: number;
        if (value === null || typeof value === 'boolean') bytes = 0;
        else if (typeof value === 'number') bytes = memoryEstimateBytes.number;
        else if (typeof value === 'string') {
          bytes = memoryEstimateBytes.stringBase + value.length * memoryEstimateBytes.utf16CodeUnit;
        } else if (typeof value === 'bigint') {
          const digits = value >= -(1n << 63n) && value < (1n << 63n)
            ? 8 : Math.ceil(value.toString(16).length / 2);
          bytes = memoryEstimateBytes.bigintBase + digits;
        } else return;
        sizes[slot]! += memoryEstimateBytes.valueSlot + bytes;
      }
    }
  }
  return sizes;
}

function validationCaptures<Row extends readonly unknown[]>(rows: RDD<Row>, columns: readonly RddColumn[]) {
  const { context } = rows;
  const matches = getRemoteTaskDescriptor(context.task(matchesColumnType));
  const validate = getRemoteTaskDescriptor(context.task(invalidField,
    matches ? { matchesColumnType: remoteFunctionCapture(matches) } : {}));
  return { columns, ...(validate && { invalidField: remoteFunctionCapture(validate) }) };
}

function invalidField(row: readonly unknown[], columns: readonly RddColumn[]): number {
  if (!Array.isArray(row) || row.length !== columns.length) return columns.length;
  for (let index = 0; index < columns.length; index++) {
    const value = row[index];
    const column = columns[index]!;
    if (value === undefined || (value === null ? column.nullable === false
      : !matchesColumnType(value, column.type))) return index;
  }
  return -1;
}

async function countValidatedRows<Row extends readonly unknown[]>(rows: RDD<Row>, columns: readonly RddColumn[], signal?: AbortSignal) {
  const count = rows.context.task(async (values: AsyncIterable<Row>) => {
    const task = TaskContext.get();
    let total = 0n;
    const isInvalid = (row: Row): boolean => {
      task.signal.throwIfAborted();
      if (invalidField(row, columns) !== -1) { return true; }
      total++;
      return false;
    };
    // Older workers only expose the async iterator.
    const invalid = task._filterRows?.(values, isInvalid);
    for await (const row of invalid ?? values) {
      if (invalid || isInvalid(row)) { return [{ total, invalid: row }]; }
    }
    return [{ total }];
  }, validationCaptures(rows, columns));
  const parts = await rows.mapPartitions<{ total: bigint; invalid?: Row }>(count)
    .collect(signal ? { signal } : {});
  let total = 0n;
  for (const part of parts) {
    if ('invalid' in part) validateDataFrameRow(part.invalid, columns);
    total += part.total;
  }
  return total;
}

interface Candidate<Value> {
  row: readonly Value[];
  valid: boolean;
}

async function orderedCandidates<Row extends readonly unknown[]>(
  rows: RDD<Row>, columns: readonly RddColumn[], projection: readonly number[],
  top: PartitionTopN, signal?: AbortSignal,
): Promise<(readonly Row[number][])[]> {
  const { context } = rows;
  const keys = top.keys;
  const tag = context.task((values: AsyncIterable<Row>) => {
    const task = TaskContext.get();
    const project = (row: Row): Candidate<Row[number]> => {
      task.signal.throwIfAborted();
      const valid = invalidField(row, columns) === -1;
      const projected = valid ? projection.map(slot => row[slot] as Row[number]) : row;
      return { row: projected, valid };
    };
    if (task._mapRowsUntil) {
      return task._mapRowsUntil(values, project, candidate => !candidate.valid);
    }
    // Older workers only expose the async iterator.
    return (async function* () {
      for await (const row of values) {
        const candidate = project(row);
        yield candidate;
        if (!candidate.valid) { return; }
      }
    })();
  }, { ...validationCaptures(rows, columns), projection });
  const compare = context.task((a: Candidate<Row[number]>, b: Candidate<Row[number]>) => {
    if (a.valid !== b.valid) return a.valid ? 1 : -1;
    if (a.valid) {
      for (const { slot, direction, nullsFirst } of keys) {
        const x = a.row[slot] as number | bigint | boolean | null;
        const y = b.row[slot] as number | bigint | boolean | null;
        if (x === null || y === null) {
          if (x !== y) return (x === null) === nullsFirst ? -1 : 1;
        } else if (x < y) return -direction;
        else if (x > y) return direction;
      }
    }
    // takeOrdered breaks ties by input order, even across partitions.
    return 0;
  }, { keys });
  const candidates = await rows.mapPartitions<Candidate<Row[number]>>(tag)
    .takeOrdered(top.capacity, compare, signal ? { signal } : {});
  return candidates.map(({ row, valid }) => {
    if (!valid) validateDataFrameRow(row, columns);
    return row;
  });
}

export function makeBatch<Value>(
  rows: readonly (readonly Value[])[],
  projection: readonly number[],
  types: readonly RddColumn['type'][] = [],
): ColumnarBatch<Value | bigint> {
  return {
    rowCount: rows.length,
    vectors: projection.map((position) => ({
      get(index: number): Value | bigint {
        const row = rows[index];
        if (row === undefined || index < 0 || index >= rows.length) {
          throw invalidArgument('DataFrame scan requested an unknown row');
        }
        const value = row[position];
        if (value === undefined) {
          throw invalidArgument('DataFrame row does not match its schema');
        }
        // Bigint columns accept safe integers but hold one type of value.
        return types[position] === 'bigint' && typeof value === 'number' ? BigInt(value) : value;
      },
    })),
  };
}

function validateDataFrameRow(row: readonly unknown[], columns: readonly RddColumn[]): void {
  if (!Array.isArray(row)) {
    throw invalidArgument('DataFrame row does not match its schema: rows must be arrays');
  }
  if (row.length !== columns.length) {
    throw invalidArgument('DataFrame row does not match its schema: ' +
      `expected ${columns.length} values, received ${row.length}`);
  }
  const index = invalidField(row, columns);
  if (index !== -1) {
    const column = columns[index]!;
    throw invalidArgument('DataFrame row does not match its schema: column ' +
      `${column.name} (${describeColumnType(column)}) received ${describeValue(row[index])}`);
  }
}

function describeColumnType({ type, nullable }: RddColumn): string {
  const name = typeof type === 'string' ? type : JSON.stringify(type);
  return nullable === false ? `${name}, not null` : name;
}

/** Names the kind of a value. Only numbers are shown, since text may be private. */
function describeValue(value: unknown): string {
  if (value === null || value === undefined) return String(value);
  if (typeof value === 'number' || typeof value === 'bigint') return `${typeof value} ${value}`;
  return typeof value === 'object' ? value.constructor?.name ?? 'object' : typeof value;
}

function matchesColumnType(value: unknown, type: RddColumn['type']): boolean {
  switch (type) {
    case 'unknown': return true;
    case 'boolean': return typeof value === 'boolean';
    case 'string': return typeof value === 'string';
    case 'integer':
      return typeof value === 'number' && Number.isInteger(value) &&
        value >= -0x80000000 && value <= 0x7fffffff;
    case 'bigint':
      return typeof value === 'bigint'
        ? value >= -(1n << 63n) && value < (1n << 63n)
        : typeof value === 'number' && Number.isSafeInteger(value);
    case 'double': return typeof value === 'number';
    case 'timestamp':
    case 'timestamptz':
      return value !== null && typeof value === 'object' && 'kind' in value && value.kind === 'timestamp' &&
        'withTimeZone' in value &&
        value.withTimeZone === (type === 'timestamptz');
    default:
      return value !== null && typeof value === 'object' && 'kind' in value &&
        (value.kind === type || (value.kind === 'interval' && 'type' in value && value.type === type));
  }
}

async function* partialGroups<Row extends readonly unknown[]>(
  rows: RDD<Row>, columns: readonly RddColumn[], plan: PartitionAggregation, signal?: AbortSignal,
): AsyncGenerator<PartitionGroup> {
  const reduce = rows.context.task(async function* (values: AsyncIterable<Row>) {
    function evaluate(expression: PartitionIntegerExpression, row: Row): bigint | null | undefined {
      if (expression.kind === 'literal') return expression.value;
      if (expression.kind === 'slot') {
        const value = row[expression.slot];
        return value === null ? null : BigInt(value as number | bigint);
      }
      const left = evaluate(expression.left, row);
      const right = evaluate(expression.right, row);
      if (left === undefined || right === undefined) return;
      if (left === null || right === null) return null;
      const result = expression.op === '+' ? left + right :
        expression.op === '-' ? left - right : left * right;
      const bits = expression.type === 'integer' ? 32 : 64;
      return BigInt.asIntN(bits, result) === result ? result : undefined;
    }
    function accepts(predicate: PartitionPredicate, row: Row): boolean | null {
      switch (predicate.kind) {
        case 'literal': return predicate.value;
        case 'boolean': return row[predicate.slot] as boolean | null;
        case 'equal': {
          const value = row[predicate.slot];
          return value === null ? null : (value === predicate.value) !== predicate.negated;
        }
        case 'null': return (row[predicate.slot] === null) !== predicate.negated;
        case 'truth': {
          const value = accepts(predicate.child, row);
          return (value === predicate.value) !== predicate.negated;
        }
        case 'not': {
          const value = accepts(predicate.child, row);
          return value === null ? null : !value;
        }
        case 'and':
        case 'or': {
          const left = accepts(predicate.left, row);
          const right = accepts(predicate.right, row);
          if (predicate.kind === 'and') {
            return left === false || right === false ? false :
              left === null || right === null ? null : true;
          }
          return left === true || right === true ? true :
            left === null || right === null ? null : false;
        }
        case 'compare': {
          const raw = row[predicate.slot];
          if (raw === null) return null;
          const value = BigInt(raw as number | bigint);
          switch (predicate.op) {
            case '=': return value === predicate.value;
            case '!=': return value !== predicate.value;
            case '<': return value < predicate.value;
            case '<=': return value <= predicate.value;
            case '>': return value > predicate.value;
            case '>=': return value >= predicate.value;
          }
        }
      }
    }
    function keyValue(row: Row, slot: number): PartitionValue {
      const value = row[slot] as PartitionValue;
      return columns[slot]!.type === 'bigint' && value !== null ? BigInt(value) : value;
    }
    const groups = new Map<PartitionValue, PartitionGroup>();
    const first = plan.keys[0];
    const task = TaskContext.get();
    let failure: { invalid: Row } | { fallback: true } | undefined;
    const accumulate = (row: Row): boolean => {
      task.signal.throwIfAborted();
      if (invalidField(row, columns) !== -1) {
        failure = { invalid: row };
        return true;
      }
      if (plan.filter && accepts(plan.filter, row) !== true) { return false; }
      // Only composite keys need encoding. For a scalar aggregate the sole group uses null.
      let keys: PartitionValue[] | undefined;
      let key: PartitionValue;
      if (plan.keys.length > 1) {
        keys = plan.keys.map(slot => keyValue(row, slot));
        key = JSON.stringify(keys, (_, v) => typeof v === 'bigint' ? v.toString() : v);
      } else {
        key = first === undefined ? null : keyValue(row, first);
      }
      let group = groups.get(key);
      if (!group) {
        keys ??= first === undefined ? [] : [key];
        group = { keys, states: plan.calls.map(() => ({ count: 0n, total: 0n, low: 0n, high: 0n })) };
        groups.set(key, group);
      }
      for (let i = 0; i < plan.calls.length; i++) {
        const { op, slot, filter, expression } = plan.calls[i]!;
        if (filter && accepts(filter, row) !== true) continue;
        const value = expression ? evaluate(expression, row) :
          slot === null ? 1n : row[slot];
        if (value === undefined) {
          failure = { fallback: true };
          return true;
        }
        if (value === null) continue;
        const state = group.states[i]!;
        state.count++;
        if (op === 'count') continue;
        state.total += BigInt(value as number | bigint);
        if (state.total < state.low) state.low = state.total;
        if (state.total > state.high) state.high = state.total;
      }
      return groups.size >= 4096;
    };
    // Pause the input while each batch is emitted, including on older workers.
    const boundaries = task._filterRows?.(values, accumulate);
    for await (const row of boundaries ?? values) {
      if (!boundaries && !accumulate(row)) { continue; }
      if (failure) {
        yield failure;
        return;
      }
      yield* groups.values();
      groups.clear();
    }
    yield* groups.values();
  }, { ...validationCaptures(rows, columns), plan });
  const parts = rows.mapPartitions<PartitionGroup | { invalid: Row } | { fallback: true }>(reduce);
  for await (const part of parts.toLocalIterator(signal ? { signal } : {})) {
    if ('invalid' in part) validateDataFrameRow(part.invalid, columns);
    else if ('fallback' in part) throw new PartitionExpressionFallback();
    else yield part;
  }
}

interface JoinSource {
  rows: RDD<readonly unknown[]>;
  columns: readonly RddColumn[];
  slots: number[];
  keys: readonly number[];
  types: string[];
}

const joinSources = new WeakMap<PartitionJoinInput, JoinSource>();

function joinInput(left: JoinSource): PartitionJoinInput {
  const input: PartitionJoinInput = {
    join(other, mode, signal) {
      const right = joinSources.get(other);
      if (!right || left.rows.context !== right.rows.context ||
          left.keys.length !== right.keys.length ||
          left.keys.some((key, i) => left.types[key] !== right.types[right.keys[i]!])) return;
      return adaptiveJoin(left, right, mode, signal);
    },
  };
  joinSources.set(input, left);
  return input;
}

type JoinValue = PartitionValue[] | { invalid: readonly unknown[]; side: string };

function keyedRows(source: JoinSource, side: string, keysOnly = false) {
  const { rows, columns, slots, keys, types } = source;
  const mapper = rows.context.task((row: readonly unknown[]): readonly [string, JoinValue] => {
    TaskContext.get().signal.throwIfAborted();
    if (invalidField(row, columns) !== -1) return ['invalid', { invalid: row, side }];
    if (keysOnly) {
      const tuple = keys.map(slot => {
        const value = row[slots[slot]!] as PartitionValue;
        return types[slot] === 'bigint' && value !== null ? BigInt(value) : value;
      });
      const key = tuple.includes(null) ? side : JSON.stringify(tuple, (_, v) =>
        typeof v === 'bigint' ? v.toString() : v);
      return [key, []];
    }
    const values = slots.map((slot, i) => {
      const v = row[slot] as PartitionValue;
      return types[i] === 'bigint' && v !== null ? BigInt(v) : v;
    });
    const tuple = keys.map(slot => values[slot]);
    // SQL equality never matches null, including another null on the opposite side.
    const key = tuple.includes(null) ? side : JSON.stringify(tuple, (_, v) =>
      typeof v === 'bigint' ? v.toString() : v);
    return [key, values];
  }, { ...validationCaptures(rows, columns), slots, keys, types, side, keysOnly });
  return rows.mapToPair<string, JoinValue>(mapper);
}

type JoinGroup = readonly [string, readonly [readonly JoinValue[], readonly JoinValue[]]];

function membershipRows(source: JoinSource) {
  const { context } = source.rows;
  const cacheBytes = 1024 * 1024;
  const distinct = context.task(async function* (
    rows: AsyncIterable<readonly [string, JoinValue]>,
  ) {
    const seen = new Set<string>();
    let bytes = 0;
    for await (const pair of rows) {
      TaskContext.get().signal.throwIfAborted();
      const [key] = pair;
      if (key === 'invalid') {
        yield pair;
        continue;
      }
      // A null right key cannot match any SQL equality key.
      if (key === 'right' || seen.has(key)) continue;
      const size = 32 + key.length * 2;
      if (bytes + size > cacheBytes) {
        seen.clear();
        bytes = 0;
      }
      if (size <= cacheBytes) {
        seen.add(key);
        bytes += size;
      }
      yield pair;
    }
  }, { cacheBytes });
  const pair = context.task((value: readonly [string, JoinValue]) => value);
  return keyedRows(source, 'right', true).mapPartitions(distinct).mapToPair(pair);
}

async function* shuffleJoin(
  left: JoinSource, right: JoinSource, mode: PartitionJoinMode, signal?: AbortSignal,
): AsyncGenerator<PartitionValue[]> {
  const rhs = mode === 'semi' || mode === 'anti'
    ? membershipRows(right) : keyedRows(right, 'right');
  const grouped = keyedRows(left, 'left').cogroup(rhs);
  const leftWidth = left.slots.length;
  const rightWidth = right.slots.length;
  const expand = left.rows.context.task(async function* (groups: AsyncIterable<JoinGroup>) {
    const abort = TaskContext.get().signal;
    for await (const [key, [a, b]] of groups) {
      abort.throwIfAborted();
      if (key === 'invalid') {
        yield a[0] ?? b[0]!;
        return;
      }
      const lhs = a as PartitionValue[][];
      const rhs = b as PartitionValue[][];
      if (mode === 'semi' || mode === 'anti') {
        if ((mode === 'semi') === Boolean(rhs.length)) yield* lhs;
      } else if (lhs.length && rhs.length) {
        for (const x of lhs) {
          for (const y of rhs) {
            abort.throwIfAborted();
            yield x.concat(y);
          }
        }
      } else if (lhs.length && (mode === 'left' || mode === 'full')) {
        for (const x of lhs) yield x.concat(Array<null>(rightWidth).fill(null));
      } else if (rhs.length && (mode === 'right' || mode === 'full')) {
        for (const y of rhs) yield Array<PartitionValue>(leftWidth).fill(null).concat(y);
      }
    }
  }, { leftWidth, rightWidth, mode });
  const result = grouped.mapPartitions<JoinValue>(expand);
  const { context } = left.rows;
  const target = context.conf.getInt('spark.sql.adaptive.advisoryPartitionSizeInBytes', 4 * 1024 * 1024);
  if (target < 0) throw invalidArgument('Adaptive partition size must be non-negative');
  const batches = context.iteratePartitionBatches(
    result, signal ? { signal } : {}, undefined, context.defaultParallelism,
    target ? plan => adaptiveShuffleReads(plan, mode, target) : undefined,
  );
  for await (const batch of batches) {
    for (const row of batch) {
      signal?.throwIfAborted();
      if (Array.isArray(row)) yield row;
      else validateDataFrameRow(row.invalid, row.side === 'left' ? left.columns : right.columns);
    }
  }
}

type JoinIndex = Map<string, PartitionValue[][]>;
interface BroadcastCandidate {
  index: JoinIndex;
  bytes: number;
}

function residentIndex(
  source: JoinSource, limit: number, signal?: AbortSignal, keysOnly = false,
): BroadcastCandidate | undefined {
  const partitions = source.rows._residentPartitions(INTERNAL_FACTORY_TOKEN);
  if (!partitions) return;
  if (!keysOnly) {
    let remaining = limit;
    for (const partition of partitions) {
      remaining -= partition.length * (32 + source.slots.length * 16);
      if (remaining < 0) return;
    }
  }
  const index: JoinIndex = new Map();
  const present: PartitionValue[][] = [];
  // Bound temporary storage before encoding. A long string can dominate a single row.
  let estimate = 0;
  for (const partition of partitions) {
    for (const row of partition) {
      signal?.throwIfAborted();
      validateDataFrameRow(row, source.columns);
      if (source.keys.some(key => row[source.slots[key]!] === null)) continue;
      if (keysOnly) {
        const values = source.keys.map(slot => {
          const value = row[source.slots[slot]!] as PartitionValue;
          return source.types[slot] === 'bigint' && value !== null ? BigInt(value) : value;
        });
        const temporary = values.reduce<number>((bytes, value) =>
          bytes + (typeof value === 'string' ? 2 * value.length + 16 : 16), 0);
        if (temporary > limit) return;
        const key = JSON.stringify(values, (_, v) =>
          typeof v === 'bigint' ? v.toString() : v);
        if (!index.has(key)) {
          estimate += 64 + key.length * 2;
          if (estimate > limit) return;
          index.set(key, present);
        }
        continue;
      }
      const values = source.slots.map((slot, i) => {
        const v = row[slot] as PartitionValue;
        estimate += typeof v === 'string' ? 2 * v.length + 16 : 16;
        return source.types[i] === 'bigint' && v !== null ? BigInt(v) : v;
      });
      if (estimate > limit) return;
      const key = JSON.stringify(source.keys.map(slot => values[slot]), (_, v) =>
        typeof v === 'bigint' ? v.toString() : v);
      const bucket = index.get(key);
      estimate += 32;
      if (bucket) bucket.push(values);
      else {
        estimate += 64 + key.length * 2;
        index.set(key, [values]);
      }
      if (estimate > limit) return;
    }
  }
  const bytes = serialize(index).byteLength;
  return bytes <= limit ? { index, bytes } : undefined;
}

function chooseBroadcast(
  left: JoinSource, right: JoinSource, mode: PartitionJoinMode, limit: number, signal?: AbortSignal,
) {
  // Outer joins must probe the preserved side. Semi and anti joins always probe the left.
  const rhs = mode === 'right' ? undefined : residentIndex(
    right, limit, signal, mode === 'semi' || mode === 'anti',
  );
  const lhs = mode === 'inner' || mode === 'right' ? residentIndex(left, limit, signal) : undefined;
  const buildLeft = Boolean(lhs && (!rhs || lhs.bytes < rhs.bytes));
  return { candidate: buildLeft ? lhs : rhs, buildLeft };
}

async function* adaptiveJoin(
  left: JoinSource, right: JoinSource, mode: PartitionJoinMode, signal?: AbortSignal,
): AsyncGenerator<PartitionValue[]> {
  signal?.throwIfAborted();
  const { context } = left.rows;
  const limit = context.conf.getInt('spark.sql.autoBroadcastJoinThreshold', 1024 * 1024);
  if (limit < -1) {
    throw invalidArgument('spark.sql.autoBroadcastJoinThreshold must be a byte count or -1');
  }
  if (limit <= 0 || mode === 'full') {
    yield* shuffleJoin(left, right, mode, signal);
    return;
  }
  const { candidate, buildLeft } = chooseBroadcast(left, right, mode, limit, signal);
  if (!candidate) {
    yield* shuffleJoin(left, right, mode, signal);
    return;
  }
  const build = buildLeft ? left : right;
  const probe = buildLeft ? right : left;
  const width = build.slots.length;
  build.rows._markResidentRead(INTERNAL_FACTORY_TOKEN);
  const lookup = context.broadcast(candidate.index);
  try {
    const expand = context.task(async function* (pairs: AsyncIterable<readonly [string, JoinValue]>) {
      const abort = TaskContext.get().signal;
      const index = lookup.value;
      for await (const [key, row] of pairs) {
        abort.throwIfAborted();
        if (!Array.isArray(row)) {
          yield row;
          return;
        }
        const matches = index.get(key);
        if (mode === 'semi' || mode === 'anti') {
          if ((mode === 'semi') === Boolean(matches)) yield row;
        } else if (matches) {
          for (const match of matches) {
            abort.throwIfAborted();
            yield buildLeft ? match.concat(row) : row.concat(match);
          }
        } else if (mode !== 'inner') {
          const empty = Array<PartitionValue>(width).fill(null);
          yield buildLeft ? empty.concat(row) : row.concat(empty);
        }
      }
    }, { lookup, buildLeft, width, mode });
    const result = keyedRows(probe, buildLeft ? 'right' : 'left').mapPartitions<JoinValue>(expand);
    for await (const row of result.toLocalIterator(signal ? { signal } : {})) {
      if (Array.isArray(row)) yield row;
      else validateDataFrameRow(row.invalid, probe.columns);
    }
  } finally {
    lookup.destroy();
  }
}
