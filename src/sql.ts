import {
  SqlSession,
} from 'spark-sql';
import type {
  Column,
  ColumnBatch,
  QueryExecutionOptions,
  QueryStream,
  SqlSessionOptions,
  SqlRow,
  SqlValue,
  TableProvider,
} from 'spark-sql';
import { SparkConf } from './conf.js';
import { invalidArgument } from './errors.js';
import { SparkContext } from './context.js';
import type { RDD } from './rdd.js';

const defaultBatchSize = 4_096;

/** Creates or retrieves a local Spark session. */
export class SparkSession {
  static #active: SparkSession | undefined;

  readonly sparkContext: SparkContext;
  readonly #sqlSession: SqlSession;
  #nextDataFrameTable = 0;

  constructor(sparkContext = new SparkContext(), sqlOptions: SqlSessionOptions = {}) {
    this.sparkContext = sparkContext;
    this.#sqlSession = new SqlSession(sqlOptions);
  }

  static builder(): SparkSessionBuilder {
    return new SparkSessionBuilder();
  }

  static getActiveSession(): SparkSession | undefined {
    return SparkSession.#active?.sparkContext.isStopped
      ? undefined
      : SparkSession.#active;
  }

  sql(query: string, options: QueryExecutionOptions = {}): DataFrame {
    this._assertActive();
    if (query.trim().length === 0) throw invalidArgument('SQL query must not be empty');
    return new DataFrame(this, query, options);
  }

  /** Registers a SQL table provider for queries in this session. */
  registerTable(name: string, provider: TableProvider): this {
    this._assertActive();
    this.#sqlSession.register(name, provider);
    return this;
  }

  createDataFrame(
    rows: RDD<SqlRow>,
    schema: readonly Column[],
    tableName?: string,
  ): DataFrame {
    this._assertActive();
    if (rows.context !== this.sparkContext) {
      throw invalidArgument('DataFrame RDD must belong to this SparkSession');
    }
    if (schema.length === 0) {
      throw invalidArgument('DataFrame schema must contain at least one column');
    }
    const name = tableName ?? `_spark_dataframe_${this.#nextDataFrameTable}`;
    this.#nextDataFrameTable += 1;
    const columns = schema.map((column) => ({ ...column }));
    const positions = new Map(
      columns.map((column, index) => [identifierKey(column.name), index]),
    );
    if (positions.size !== columns.length || columns.some(({ name: columnName }) =>
      columnName.trim().length === 0)) {
      throw invalidArgument('DataFrame column names must be non-empty and unique');
    }

    const source: TableProvider & { readonly estimatedRows?: number } = {
      columns,
      async *scan(request): AsyncGenerator<ColumnBatch, void, unknown> {
        const projection = request.columns.map((column) => {
          const position = positions.get(identifierKey(column.name));
          if (position === undefined) {
            throw invalidArgument(`Unknown DataFrame column ${column.name}`);
          }
          return position;
        });
        let batchRows: SqlRow[] = [];
        for await (const row of rows.toLocalIterator(
          request.signal === undefined ? {} : { signal: request.signal },
        )) {
          validateDataFrameRow(row, columns);
          batchRows.push(row);
          if (batchRows.length >= defaultBatchSize) {
            yield makeBatch(batchRows, projection);
            batchRows = [];
          }
        }
        if (batchRows.length > 0) yield makeBatch(batchRows, projection);
      },
    };
    this.#sqlSession.register(name, source);
    return this.sql(`SELECT * FROM ${quoteIdentifier(name)}`);
  }

  async registerDataFrameAsTable(dataFrame: DataFrame, name: string): Promise<this> {
    this._assertActive();
    if (dataFrame.session !== this) {
      throw invalidArgument('DataFrame belongs to a different SparkSession');
    }
    const columns = await dataFrame.schema();
    this.#sqlSession.register(name, dataFrame.asTableProvider(columns));
    return this;
  }

  async stop(): Promise<void> {
    if (SparkSession.#active === this) SparkSession.#active = undefined;
    await this.sparkContext.stop();
  }

  /** @internal */
  get sqlSession(): SqlSession {
    this._assertActive();
    return this.#sqlSession;
  }

  /** @internal */
  _assertActive(): void {
    this.sparkContext._assertActive();
  }

  /** @internal */
  static activate(session: SparkSession): void {
    SparkSession.#active = session;
  }
}

/** Configures a SparkSession before creating it. */
export class SparkSessionBuilder {
  readonly #conf = new SparkConf();
  #sqlOptions: SqlSessionOptions = {};

  sqlOptions(options: SqlSessionOptions): this {
    this.#sqlOptions = {
      ...options,
      ...(options.limits !== undefined && { limits: { ...options.limits } }),
    };
    return this;
  }

  appName(name: string): this {
    this.#conf.setAppName(name);
    return this;
  }

  master(master: string): this {
    this.#conf.setMaster(master);
    return this;
  }

  config(key: string, value: string | number | boolean): this;
  config(values: Readonly<Record<string, string | number | boolean>>): this;
  config(
    keyOrValues: string | Readonly<Record<string, string | number | boolean>>,
    value?: string | number | boolean,
  ): this {
    if (typeof keyOrValues === 'string') {
      if (value === undefined) {
        throw invalidArgument('A value is required when setting one configuration key');
      }
      this.#conf.set(keyOrValues, String(value));
      return this;
    }
    for (const [key, item] of Object.entries(keyOrValues)) {
      this.#conf.set(key, String(item));
    }
    return this;
  }

  getOrCreate(): SparkSession {
    const active = SparkSession.getActiveSession();
    if (active !== undefined) return active;
    const session = new SparkSession(new SparkContext(this.#conf), this.#sqlOptions);
    SparkSession.activate(session);
    return session;
  }
}

/** A lazily planned SQL query over the Spark SQL session. */
export class DataFrame {
  readonly session: SparkSession;
  readonly #query: string;
  readonly #options: QueryExecutionOptions;

  /** @internal */
  constructor(
    session: SparkSession,
    query: string,
    options: QueryExecutionOptions,
  ) {
    this.session = session;
    this.#query = query;
    this.#options = options;
  }

  select(...expressions: readonly string[]): DataFrame {
    validateExpressions('select', expressions);
    return this.#derive(`SELECT ${expressions.join(', ')} FROM ${this.#source()}`);
  }

  filter(condition: string): DataFrame {
    validateExpression('filter', condition);
    return this.#derive(`SELECT * FROM ${this.#source()} WHERE ${condition}`);
  }

  where(condition: string): DataFrame {
    return this.filter(condition);
  }

  orderBy(...expressions: readonly string[]): DataFrame {
    validateExpressions('orderBy', expressions);
    return this.#derive(
      `SELECT * FROM ${this.#source()} ORDER BY ${expressions.join(', ')}`,
    );
  }

  limit(count: number): DataFrame {
    if (!Number.isSafeInteger(count) || count < 0) {
      throw invalidArgument('limit() requires a non-negative safe integer');
    }
    return this.#derive(`SELECT * FROM ${this.#source()} LIMIT ${count}`);
  }

  distinct(): DataFrame {
    return this.#derive(`SELECT DISTINCT * FROM ${this.#source()}`);
  }

  groupBy(...expressions: readonly string[]): GroupedDataFrame {
    for (const expression of expressions) validateExpression('groupBy', expression);
    return new GroupedDataFrame(this, expressions);
  }

  agg(...expressions: readonly string[]): DataFrame {
    validateExpressions('agg', expressions);
    return this.#derive(
      `SELECT ${expressions.join(', ')} FROM ${this.#source()}`,
    );
  }

  async schema(): Promise<readonly Column[]> {
    const stream = await this.#openStream();
    await closeRows(stream);
    return stream.columns;
  }

  async columns(): Promise<readonly string[]> {
    return (await this.schema()).map(({ name }) => name);
  }

  async collect(): Promise<SqlRow[]> {
    const stream = await this.#openStream();
    const iterator = stream.rows[Symbol.asyncIterator]();
    const rows: SqlRow[] = [];
    try {
      for (;;) {
        this.#options.signal?.throwIfAborted();
        const next = await iterator.next();
        if (next.done) break;
        rows.push(next.value);
      }
      return rows;
    } finally {
      await iterator.return?.();
    }
  }

  async count(): Promise<bigint> {
    const stream = await this.#openStream();
    const iterator = stream.rows[Symbol.asyncIterator]();
    let count = 0n;
    try {
      for (;;) {
        this.#options.signal?.throwIfAborted();
        const next = await iterator.next();
        if (next.done) return count;
        count += 1n;
      }
    } finally {
      await iterator.return?.();
    }
  }

  async show(
    count = 20,
    options: { readonly truncate?: number | false } = {},
  ): Promise<string> {
    if (!Number.isSafeInteger(count) || count < 0) {
      throw invalidArgument('show() requires a non-negative safe integer');
    }
    if (options.truncate !== undefined && options.truncate !== false &&
      (!Number.isSafeInteger(options.truncate) || options.truncate < 0)) {
      throw invalidArgument('show() truncate must be a non-negative safe integer');
    }
    const columns = await this.schema();
    const rows = await this.limit(count).collect();
    const truncate = options.truncate ?? 20;
    const display = (value: unknown): string => {
      const text = formatValue(value);
      return truncate === false || text.length <= truncate
        ? text
        : `${text.slice(0, Math.max(0, truncate - 3))}...`;
    };
    const widths = columns.map((column) => display(column.name).length);
    for (const row of rows) {
      for (let index = 0; index < widths.length; index += 1) {
        widths[index] = Math.max(widths[index]!, display(row[index]).length);
      }
    }
    const renderRow = (values: readonly unknown[]): string =>
      `| ${values.map((value, index) => display(value).padEnd(widths[index] ?? 0)).join(' | ')} |`;
    const separator = `+-${widths.map((width) => '-'.repeat(width)).join('-+-')}-+`;
    const lines = [separator, renderRow(columns.map(({ name }) => name)), separator];
    for (const row of rows) lines.push(renderRow(row));
    lines.push(separator);
    return lines.join('\n');
  }

  /** @internal */
  asTableProvider(columns: readonly Column[]): TableProvider {
    const dataFrame = this;
    const positions = new Map(
      columns.map((column, index) => [identifierKey(column.name), index]),
    );
    return {
      columns,
      async *scan(request) {
        const projection = request.columns.map((column) => {
          const position = positions.get(identifierKey(column.name));
          if (position === undefined) {
            throw invalidArgument(`Unknown DataFrame column ${column.name}`);
          }
          return position;
        });
        const stream = await dataFrame.#openStream(request.signal);
        const iterator = stream.rows[Symbol.asyncIterator]();
        let batchRows: SqlRow[] = [];
        try {
          for (;;) {
            request.signal?.throwIfAborted();
            const next = await iterator.next();
            if (next.done) break;
            batchRows.push(next.value);
            if (batchRows.length >= defaultBatchSize) {
              yield makeBatch(batchRows, projection);
              batchRows = [];
            }
          }
          if (batchRows.length > 0) yield makeBatch(batchRows, projection);
        } finally {
          await iterator.return?.();
        }
      },
    };
  }

  /** @internal */
  get queryText(): string {
    return this.#query;
  }

  /** @internal */
  deriveQuery(query: string): DataFrame {
    return this.#derive(query);
  }

  #derive(query: string): DataFrame {
    this.session._assertActive();
    return new DataFrame(this.session, query, this.#options);
  }

  #source(): string {
    return `(${this.#query}) AS ${quoteIdentifier('_spark_dataframe_source')}`;
  }

  #openStream(signal?: AbortSignal): Promise<QueryStream> {
    const signals = [this.#options.signal, signal]
      .filter((item): item is AbortSignal => item !== undefined);
    const effectiveSignal = signals.length > 1
      ? AbortSignal.any(signals)
      : signals[0];
    return this.session.sqlSession.stream(this.#query, {
      ...this.#options,
      ...(effectiveSignal === undefined ? {} : { signal: effectiveSignal }),
    });
  }
}

export class GroupedDataFrame {
  readonly #dataFrame: DataFrame;
  readonly #expressions: readonly string[];

  /** @internal */
  constructor(dataFrame: DataFrame, expressions: readonly string[]) {
    this.#dataFrame = dataFrame;
    this.#expressions = expressions;
  }

  agg(...aggregates: readonly string[]): DataFrame {
    validateExpressions('agg', aggregates);
    const selection = [...this.#expressions, ...aggregates].join(', ');
    const grouping = this.#expressions.length === 0
      ? ''
      : ` GROUP BY ${this.#expressions.join(', ')}`;
    return this.#dataFrame.deriveQuery(
      `SELECT ${selection} FROM (${this.#dataFrame.queryText}) ` +
        `AS ${quoteIdentifier('_spark_group_source')}${grouping}`,
    );
  }
}

function validateExpressions(name: string, expressions: readonly string[]): void {
  if (expressions.length === 0) {
    throw invalidArgument(`${name}() requires at least one expression`);
  }
  for (const expression of expressions) validateExpression(name, expression);
}

function validateExpression(name: string, expression: string): void {
  if (expression.trim().length === 0) {
    throw invalidArgument(`${name}() expressions must not be empty`);
  }
}

function quoteIdentifier(value: string): string {
  return `\`${value.replaceAll('`', '``')}\``;
}

function identifierKey(value: string): string {
  return value.toLocaleLowerCase('en-US');
}

function makeBatch(rows: readonly SqlRow[], projection: readonly number[]): ColumnBatch {
  return {
    rowCount: rows.length,
    vectors: projection.map((position) => ({
      get(index: number): SqlValue {
        const row = rows[index];
        if (row === undefined || index < 0 || index >= rows.length) {
          throw invalidArgument('DataFrame scan requested an unknown row');
        }
        const value = row[position];
        if (value === undefined) {
          throw invalidArgument('DataFrame row does not match its schema');
        }
        return value;
      },
    })),
  };
}

function validateDataFrameRow(row: SqlRow, columns: readonly Column[]): void {
  if (!Array.isArray(row) || row.length !== columns.length) {
    throw invalidArgument('DataFrame row does not match its schema');
  }
  for (let index = 0; index < row.length; index += 1) {
    const value = row[index];
    const column = columns[index]!;
    if (value === undefined || (value === null && column.nullable === false) ||
      (value !== null && !matchesColumnType(value, column.type))) {
      throw invalidArgument('DataFrame row does not match its schema');
    }
  }
}

function matchesColumnType(value: SqlValue, type: Column['type']): boolean {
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
      return value !== null && typeof value === 'object' && value.kind === 'timestamp' &&
        value.withTimeZone === (type === 'timestamptz');
    default:
      return value !== null && typeof value === 'object' &&
        (value.kind === type || (value.kind === 'interval' && value.type === type));
  }
}

async function closeRows(stream: QueryStream): Promise<void> {
  const iterator = stream.rows[Symbol.asyncIterator]();
  await iterator.return?.();
}

function formatValue(value: unknown): string {
  if (value === null || value === undefined) return 'null';
  if (typeof value === 'bigint') return value.toString();
  if (typeof value === 'object') {
    try {
      return JSON.stringify(value) ?? String(value);
    } catch {
      return String(value);
    }
  }
  return String(value);
}
