import { isDeepStrictEqual } from 'node:util';
import { DataFrameWriter } from './frame-writer.js';
import type { HudiReadOptions } from './hudi-source.js';
export { DataFrameWriter, type SaveMode, type WriteOption } from './frame-writer.js';
export type { HudiReadOptions } from './hudi-source.js';
import type { KafkaReadOptions } from './kafka-source.js';
export type { KafkaReadOptions } from './kafka-source.js';
export type { KafkaReadClient } from './kafka-partition.js';
import { planIcebergPartitions, type IcebergCatalog } from './iceberg-catalog.js';
import { fileRows } from './execution/file-blocks.js';
import { INTERNAL_FACTORY_TOKEN } from './internal.js';
import { rangeTableProvider } from './execution/columnar.js';
import { streamResultBatches, type ResultBatchOptions } from './execution/result-stream.js';
import { projectColumns } from './execution/selection.js';
import {
  icebergSource,
  writableIcebergSource,
  SqlError,
  formatDate,
  formatDecimal,
  formatInterval,
  formatTimestamp,
  SqlSession,
} from 'spark-sql';
import type {
  Column,
  ColumnBatch,
  IcebergColumn,
  IcebergScanTable,
  IcebergMutationTable,
  IcebergSourceOptions,
  QueryExecutionOptions,
  QueryStream,
  SqlSessionOptions,
  SqlRow,
  SqlValue,
  TableProvider,
} from 'spark-sql';
import { identifierKey, rddTableProvider } from './execution/rdd-source.js';
export { rddTableProvider } from './execution/rdd-source.js';
import { SparkConf } from './conf.js';
import { invalidArgument } from './errors.js';
import { SparkContext } from './context.js';
import type { RDD } from './rdd.js';

function workerIcebergTable(
  context: SparkContext, identifier: string, table: IcebergScanTable,
): IcebergScanTable {
  return {
    ...(table.schema && { schema: table.schema }),
    ...(table.metadata && { metadata: table.metadata }),
    async *scanColumns({ columns, snapshotId, ref, where, signal }) {
      const active = context._outputSignal(signal);
      active.throwIfAborted();
      const plans = await planIcebergPartitions(identifier, table, {
        columns, ...(where && { where }), ...(snapshotId !== undefined && { snapshotId }),
        ...(ref !== undefined && { ref }),
      }, context.defaultParallelism);
      const partitions = context._createRDD<Record<string, unknown>>(
        INTERNAL_FACTORY_TOKEN, 'IcebergFileRDD', plans.length, [],
        () => { throw invalidArgument('Iceberg worker scan requires a remote context'); },
        async id => ({ source: plans[id]!, operations: [] }),
      );
      const batch = () => Object.fromEntries(columns.map(name => [name, [] as unknown[]]));
      let values = batch();
      let rowCount = 0;
      for await (const row of fileRows(partitions, active)) {
        for (const name of columns) values[name]!.push(row[name]);
        if (++rowCount === 4096) {
          yield { rowCount, columns: values };
          values = batch();
          rowCount = 0;
        }
      }
      if (rowCount) yield { rowCount, columns: values };
    },
  };
}

export interface LanceReadOptions {
  /** Name of the same dataset registered on each remote worker. */
  readonly workerDataset?: string;
  readonly versionAsOf?: number | bigint;
  readonly branch?: string;
  readonly tag?: string;
  readonly batchSize?: number;
}

export interface DeltaReadOptions {
  /** Name of the same table registered on each remote worker. */
  readonly workerTable?: string;
  /** Resolve the table at a particular Delta log version. */
  readonly versionAsOf?: number | bigint;
  /** Resolve the last commit at or before this time. */
  readonly timestampAsOf?: Date | number | string;
  /** Maximum rows per Delta source batch. */
  readonly batchSize?: number;
}

/** Creates or retrieves a Spark session. */
export class SparkSession {
  static #active: SparkSession | undefined;

  readonly sparkContext: SparkContext;
  readonly #sqlOptions: SqlSessionOptions;
  readonly #tables = new Map<string, { readonly name: string; readonly provider: TableProvider }>();
  #sqlSession: SqlSession;
  /** Sessions that older DataFrames still read, and their table names. */
  #olderSessions: { readonly session: WeakRef<SqlSession>; readonly names: Set<string> }[] = [];
  #nextDataFrameTable = 0;

  constructor(sparkContext = new SparkContext(), sqlOptions: SqlSessionOptions = {}) {
    this.sparkContext = sparkContext;
    this.#sqlOptions = sqlOptions;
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

  /** Half-open signed 64-bit range with a single bigint id column. */
  range(end: number | bigint): DataFrame;
  range(start: number | bigint, end: number | bigint, step?: number | bigint, numPartitions?: number): DataFrame;
  range(first: number | bigint, second?: number | bigint, step: number | bigint = 1n,
    numPartitions?: number): DataFrame {
    this._assertActive();
    const integer = (value: number | bigint): bigint => {
      if (typeof value !== 'bigint' && !Number.isSafeInteger(value)) {
        throw invalidArgument('range() requires safe integers or bigint values');
      }
      const result = BigInt(value);
      if (BigInt.asIntN(64, result) !== result) throw invalidArgument('range() requires signed 64-bit values');
      return result;
    };
    const start = second === undefined ? 0n : integer(first);
    const end = integer(second ?? first);
    const stride = integer(step);
    if (stride === 0n) throw invalidArgument('range() step must not be zero');
    const source = rangeTableProvider(start, end, stride);
    const session = new SqlSession(this.#sqlOptions);
    const context = this.sparkContext;
    if (numPartitions !== undefined || context.isRemote) {
      const rows = context.range(start, end, stride, numPartitions)
        .map(context.task((id: bigint): SqlRow => [id]));
      session.register('range_input', rddTableProvider(rows, source.columns));
    } else {
      session.register('range_input', source);
    }
    return new DataFrame(this, 'SELECT * FROM range_input', {}, session, source.countRows,
      { kind: 'table', name: 'range_input' });
  }

  registerIcebergCatalog(name: string, catalog: IcebergCatalog): this {
    this.sparkContext.registerIcebergCatalog(name, catalog);
    return this;
  }

  /** File and table readers resolve their inputs in private SQL sessions. */
  readonly read = {
    format: (format: string): { load(path: string): DataFrame } => {
      this._assertActive();
      switch (format.trim().toLowerCase()) {
        case 'lance': return { load: path => this.read.lance(path) };
        case 'hudi': return { load: path => this.read.hudi(path) };
        case 'delta': return { load: path => this.read.delta(path) };
        case 'iceberg': return { load: name => this.read.iceberg(name) };
        case 'parquet': return { load: path => this.read.parquet(path) };
        default: throw invalidArgument('Unsupported DataFrame format: ' + format);
      }
    },
    kafka: (options: KafkaReadOptions): DataFrame => {
      this._assertActive();
      if (options.workerClient !== undefined && (!options.workerClient.trim() || !this.sparkContext.isRemote)) {
        throw invalidArgument('Kafka workerClient requires a name and a remote Spark context');
      }
      if (!options.topic?.trim()) throw invalidArgument('Kafka requires a topic');
      const { batchSize = 1024, startingOffsets = 'earliest', endingOffsets = 'latest' } = options;
      if (!Number.isSafeInteger(batchSize) || batchSize < 1) {
        throw invalidArgument('Kafka batchSize requires a positive safe integer');
      }
      const settings = {
        ...options,
        startingOffsets: typeof startingOffsets === 'object' ? {...startingOffsets} : startingOffsets,
        endingOffsets: typeof endingOffsets === 'object' ? {...endingOffsets} : endingOffsets,
      } satisfies KafkaReadOptions;
      return new DataFrame(this, 'SELECT * FROM kafka_input', {}, async signal => {
        const active = this.sparkContext._outputSignal(signal);
        active.throwIfAborted();
        const { kafkaSource } = await import('./kafka-source.js');
        const session = new SqlSession(this.#sqlOptions);
        session.register('kafka_input', await kafkaSource(settings, active, this.sparkContext));
        return session;
      });
    },
    lance: (path: string | URL, options: LanceReadOptions = {}): DataFrame => {
      this._assertActive();
      const location = path.toString();
      if (!location.trim()) throw invalidArgument('Lance path must not be empty');
      const settings = { ...options };
      const { versionAsOf, tag, branch, batchSize } = settings;
      if (settings.workerDataset !== undefined && (!settings.workerDataset.trim() || !this.sparkContext.isRemote)) {
        throw invalidArgument('Lance workerDataset requires a name and a remote Spark context');
      }
      if (tag !== undefined && (versionAsOf !== undefined || branch !== undefined)) {
        throw invalidArgument('Choose a Lance tag or a branch and version');
      }
      if (versionAsOf !== undefined && (versionAsOf < 1 ||
          (typeof versionAsOf !== 'bigint' && !Number.isSafeInteger(versionAsOf)))) {
        throw invalidArgument('Lance versionAsOf requires a positive safe integer or bigint');
      }
      if (batchSize !== undefined && (!Number.isSafeInteger(batchSize) || batchSize < 1)) {
        throw invalidArgument('Lance batchSize requires a positive safe integer');
      }
      const source = async (signal?: AbortSignal) => {
        const active = this.sparkContext._outputSignal(signal);
        active.throwIfAborted();
        const { lanceSource } = await import('./lance-source.js');
        return lanceSource(location, settings, active, this.sparkContext);
      };
      return new DataFrame(this, 'SELECT * FROM lance_input', {}, async signal => {
        const session = new SqlSession(this.#sqlOptions);
        session.register('lance_input', (await source(signal)).provider);
        return session;
      }, async ({signal}) => (await source(signal)).count());
    },
    hudi: (path: string, options: HudiReadOptions = {}): DataFrame => {
      this._assertActive();
      if (!path.trim()) throw invalidArgument('Hudi path must not be empty');
      const settings = { ...options };
      return new DataFrame(this, 'SELECT * FROM hudi_input', {}, async signal => {
        const active = this.sparkContext._outputSignal(signal);
        active.throwIfAborted();
        const { hudiSource } = await import('./hudi-source.js');
        const session = new SqlSession(this.#sqlOptions);
        const location = this.sparkContext._location(path);
        if (typeof location !== 'string') throw invalidArgument('Hudi reads require local storage');
        session.register('hudi_input', await hudiSource(location, settings, active));
        return session;
      });
    },
    delta: (path: string | URL, options: DeltaReadOptions = {}): DataFrame => {
      this._assertActive();
      if (typeof path === 'string' && !path.trim()) throw invalidArgument('Delta path must not be empty');
      const location = typeof path === 'string' ? path : new URL(path.href);
      const { versionAsOf: version, timestampAsOf, batchSize, workerTable } = options;
      if (workerTable !== undefined && (!workerTable.trim() || !this.sparkContext.isRemote)) {
        throw invalidArgument('Delta workerTable requires a name and a remote Spark context');
      }
      if (version !== undefined && timestampAsOf !== undefined) {
        throw invalidArgument('Choose versionAsOf or timestampAsOf for a Delta read');
      }
      if (version !== undefined && (version < 0 || (typeof version !== 'bigint' && !Number.isSafeInteger(version)))) {
        throw invalidArgument('Delta versionAsOf requires a non-negative safe integer or bigint');
      }
      if (batchSize !== undefined && (!Number.isSafeInteger(batchSize) || batchSize < 1)) {
        throw invalidArgument('Delta batchSize requires a positive safe integer');
      }
      const timestamp = timestampAsOf instanceof Date ? new Date(timestampAsOf.getTime()) : timestampAsOf;
      return new DataFrame(this, 'SELECT * FROM delta_input', {}, async signal => {
        const active = this.sparkContext._outputSignal(signal);
        active.throwIfAborted();
        const [{ openTable }, { deltaSource }] = await Promise.all([
          import('delta-typescript'), import('delta-typescript/sql'),
        ]);
        active.throwIfAborted();
        const table = await openTable(location, {
          ...(version !== undefined && { version }), ...(timestamp !== undefined && { timestamp }),
        });
        active.throwIfAborted();
        const session = new SqlSession(this.#sqlOptions);
        session.register('delta_input', workerTable
          ? (await import('./delta-source.js')).workerDeltaSource(this.sparkContext, table, workerTable, active, batchSize)
          : deltaSource(table, batchSize === undefined ? {} : { batchSize }));
        return session;
      });
    },
    parquet: (path: string | readonly string[]): DataFrame => {
      this._assertActive();
      const paths = typeof path === 'string' ? [path] : [...path];
      if (!paths.length || paths.some(item => !item.trim())) throw invalidArgument('Parquet path must not be empty');
      const source = async (signal?: AbortSignal) => {
        signal?.throwIfAborted();
        const { parquetSource } = await import('./parquet-source.js');
        return parquetSource(this.sparkContext, paths, signal);
      };
      return new DataFrame(this, 'SELECT * FROM parquet_input', {}, async (signal) => {
        const session = new SqlSession(this.#sqlOptions);
        const provider = icebergSource((await source(signal)).table);
        session.register('parquet_input', {
          columns: provider.columns, scan: request => provider.scan(request),
        });
        return session;
      }, async ({ signal }) => (await source(signal)).count);
    },
    iceberg: (table: string | IcebergScanTable, options: IcebergSourceOptions = {}): DataFrame => {
      this._assertActive();
      const open = (handle: IcebergScanTable) => {
        const session = new SqlSession(this.#sqlOptions);
        session.register('iceberg_input', icebergSource(handle, options));
        return session;
      };
      return new DataFrame(this, 'SELECT * FROM iceberg_input', {}, typeof table === 'string'
        ? async signal => {
            if (/^(?:[./]|file:)/.test(table) || table.includes('/') || !table.includes('.')) {
              const { LocalTable } = await import('iceberg-typescript/table');
              const location = this.sparkContext._location(table);
              if (typeof location !== 'string') throw invalidArgument('Iceberg path reads require local storage');
              return open(await LocalTable.open(location) as unknown as IcebergScanTable);
            }
            const handle = await this.sparkContext._loadIcebergTable(table, signal);
            if (!('scanColumns' in handle) || typeof handle.scanColumns !== 'function') {
              throw invalidArgument('The Iceberg catalog table must support column scans');
            }
            const source = handle as IcebergScanTable;
            return open(this.sparkContext.isRemote ? workerIcebergTable(this.sparkContext, table, source) : source);
          }
        : open(table));
    },
  };

  /** Compact a merge-on-read table using Hudi's native timeline. */
  async compactHudi(path: string, options: { signal?: AbortSignal } = {}): Promise<void> {
    this._assertWritable();
    const signal = this.sparkContext._outputSignal(options.signal);
    signal.throwIfAborted();
    const location = this.sparkContext._location(path);
    if (!path.trim() || typeof location !== 'string') throw invalidArgument('Expected a local Hudi path');
    const { openTable } = await import('hudi-typescript');
    await (await openTable(location, {signal})).compact({signal});
  }

  table(name: string): DataFrame {
    this._assertActive();
    return new DataFrame(this, `SELECT * FROM ${quoteIdentifier(name)}`, {}, this.#sqlSession,
      undefined, { kind: 'table', name });
  }

  /** @internal */
  _assertWritable() {
    this._assertActive();
    if (this.#sqlOptions.access === 'restricted') {
      throw new SqlError('ACCESS_DENIED', 'Restricted sessions do not execute SQL writes');
    }
  }

  /** @internal */
  async _writeDataFrame(frame: DataFrame, name: string, signal?: AbortSignal,
    operation: 'append' | 'overwrite' | 'partitions' = 'append', provider?: TableProvider) {
    this._assertWritable();
    signal = this.sparkContext._outputSignal(signal);
    signal.throwIfAborted();
    let target = provider ?? this.#tables.get(identifierKey(name))?.provider;
    if (!target) {
      if (!name.includes('.')) throw invalidArgument(`Unknown destination table: ${name}`);
      const table = await this.sparkContext._loadIcebergTable(name, signal);
      if (!('append' in table) || typeof table.append !== 'function' ||
          !('scanColumns' in table) || typeof table.scanColumns !== 'function') {
        throw invalidArgument('Iceberg destination requires a writable table: ' + name);
      }
      target = writableIcebergSource(table as IcebergMutationTable);
    }
    const input = await frame._bindForAction(signal);
    const columns = await input.schema();
    const names = columns.map(column => column.name);
    if (new Set(names.map(identifierKey)).size !== names.length) {
      throw invalidArgument('Append requires unique DataFrame column names');
    }
    const writer = new SqlSession(this.#sqlOptions);
    writer.register('output_table', target);
    writer.register('input_frame', input.asTableProvider(columns));
    const fields = names.map(quoteIdentifier).join(', ');
    const clause = operation === 'partitions' ? ' PARTITIONS' : '';
    return writer.execute(
      `INSERT ${operation === 'append' ? 'INTO' : 'OVERWRITE'} output_table (${fields})${clause} SELECT * FROM input_frame`,
      signal === undefined ? {} : { signal },
    );
  }

  /** Registers a SQL table provider for queries in this session. */
  registerTable(name: string, provider: TableProvider, options: RegisterTableOptions = {}): this {
    this._assertActive();
    const key = identifierKey(name);
    if (options.replace === true && this.#tables.has(key)) {
      this.#rebuildTables(key, { name, provider });
      return this;
    }
    this.#sqlSession.register(name, provider);
    this.#tables.set(key, { name, provider });
    for (const { session, names } of this.#olderSessions) {
      if (names.has(key)) continue;
      session.deref()?.register(name, provider);
      names.add(key);
    }
    return this;
  }

  /**
   * Removes a table so its name can be used again. Returns whether it existed.
   * DataFrames that were created earlier keep reading the removed table.
   */
  dropTable(name: string): boolean {
    this._assertActive();
    const key = identifierKey(name);
    if (!this.#tables.has(key)) return false;
    this.#rebuildTables(key);
    return true;
  }

  /**
   * SQL sessions cannot forget a table, so a new one takes over the others.
   * Older DataFrames keep the old session, which still receives new tables.
   */
  #rebuildTables(
    key: string,
    replacement?: { readonly name: string; readonly provider: TableProvider },
  ): void {
    const tables = new Map(this.#tables);
    if (replacement === undefined) tables.delete(key);
    else tables.set(key, replacement);
    const session = new SqlSession(this.#sqlOptions);
    for (const { name, provider } of tables.values()) session.register(name, provider);
    this.#olderSessions = this.#olderSessions.filter(({ session: older }) =>
      older.deref() !== undefined);
    this.#olderSessions.push({
      session: new WeakRef(this.#sqlSession), names: new Set(this.#tables.keys()),
    });
    this.#sqlSession = session;
    this.#tables.clear();
    for (const [tableKey, table] of tables) this.#tables.set(tableKey, table);
  }

  createDataFrame(
    rows: RDD<SqlRow>,
    schema: readonly Column[],
    tableName?: string,
    options: RegisterTableOptions = {},
  ): DataFrame {
    this._assertActive();
    if (rows.context !== this.sparkContext) {
      throw invalidArgument('DataFrame RDD must belong to this SparkSession');
    }
    const name = tableName ?? `_spark_dataframe_${this.#nextDataFrameTable}`;
    this.#nextDataFrameTable += 1;
    const source = rddTableProvider(rows, schema);
    this.registerTable(name, source, options);
    // Leave restricted reads and explicit SQL limits to the SQL session.
    const count = this._useProviderCounts ? source.countRows : undefined;
    return new DataFrame(this, `SELECT * FROM ${quoteIdentifier(name)}`, {}, this.#sqlSession,
      count, { kind: 'table', name });
  }

  async registerDataFrameAsTable(
    dataFrame: DataFrame,
    name: string,
    options: RegisterTableOptions = {},
  ): Promise<this> {
    this._assertActive();
    if (dataFrame.session !== this) {
      throw invalidArgument('DataFrame belongs to a different SparkSession');
    }
    const columns = await dataFrame.schema();
    return this.registerTable(name, dataFrame.asTableProvider(columns), options);
  }

  async stop(): Promise<void> {
    if (SparkSession.#active === this) SparkSession.#active = undefined;
    await this.sparkContext.stop();
  }

  /** @internal */
  get _useProviderCounts(): boolean {
    return this.#sqlOptions.access !== 'restricted' && !this.#sqlOptions.limits;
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

export interface RegisterTableOptions {
  /** Replaces a table that already has this name. */
  readonly replace?: boolean;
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
    const session = this.create();
    SparkSession.activate(session);
    return session;
  }

  /** Create an independent session and context, preserving the active session. */
  create(): SparkSession {
    const ignored = this.#conf.getAll().map(([key]) => key).filter((key) =>
      key.startsWith('spark.sql.') && key !== 'spark.sql.autoBroadcastJoinThreshold' &&
      key !== 'spark.sql.adaptive.advisoryPartitionSizeInBytes');
    if (ignored.length > 0) {
      process.emitWarning(`These settings have no effect in spark-typescript: ${ignored.join(', ')}. ` +
        'Use sqlOptions() to configure SQL queries');
    }
    return new SparkSession(new SparkContext(this.#conf), this.#sqlOptions);
  }
}

type FrameSession = SqlSession | ((signal?: AbortSignal) => Promise<SqlSession>);

// Only carry facts about queries constructed by the DataFrame API. Arbitrary
// SQL retains its subquery boundary, including any embedded LIMIT or FETCH.
type FrameShape =
  | { kind: 'table'; name: string }
  | { kind: 'filtered'; name: string; predicate: string }
  | { kind: 'ordered' };

// A live source can change between registration and execution. Resolve only the
// requested fields against the schema of the stream that supplies the batches.
function frameProjection(current: readonly IcebergColumn[], requested: readonly IcebergColumn[]): number[] {
  const positions = new Map(current.map((column, index) => [identifierKey(column.name), index]));
  if (positions.size !== current.length) throw invalidArgument('DataFrame column names must be unique');
  return requested.map(column => {
    const position = positions.get(identifierKey(column.name));
    if (position === undefined) throw invalidArgument(`Unknown DataFrame column ${column.name}`);
    const actual = current[position]!;
    if (actual.type !== column.type || actual.icebergType !== column.icebergType ||
        (column.nullable === false && actual.nullable !== false) ||
        !isDeepStrictEqual(actual.icebergFieldType, column.icebergFieldType)) {
      throw invalidArgument(`Incompatible DataFrame column ${column.name}. Register the DataFrame again`);
    }
    return position;
  });
}

/** A lazily planned SQL query over the Spark SQL session. */
export class DataFrame {
  readonly session: SparkSession;
  readonly #query: string;
  readonly #options: QueryExecutionOptions;
  readonly #sqlSession: FrameSession;
  readonly #shape: FrameShape | undefined;
  readonly #sourceCount: ((options: QueryExecutionOptions) => Promise<bigint>) | undefined;

  /** @internal */
  constructor(
    session: SparkSession,
    query: string,
    options: QueryExecutionOptions,
    sqlSession: FrameSession = session.sqlSession,
    sourceCount?: (options: QueryExecutionOptions) => Promise<bigint>,
    shape?: FrameShape,
  ) {
    this.#shape = shape;
    this.#sourceCount = sourceCount;
    this.session = session;
    this.#query = query;
    this.#options = options;
    // The query keeps reading the tables it was written for after one is replaced.
    this.#sqlSession = sqlSession;
  }

  /** @internal Resolve a lazy source once across schema discovery and execution. */
  async _bindForAction(signal?: AbortSignal): Promise<DataFrame> {
    if (!signal && typeof this.#sqlSession !== 'function') return this;
    const options = this.#readOptions(signal);
    const sql = await this.#resolveSession(options.signal);
    return new DataFrame(this.session, this.#query, options, sql);
  }

  get write(): DataFrameWriter {
    return new DataFrameWriter(this, this.#options.signal);
  }

  /** Append by column name to a registered provider or a qualified Iceberg table. */
  writeTo(name: string) {
    return {
      append: () => this.session._writeDataFrame(this, name, this.#options.signal),
      overwritePartitions: () => this.session._writeDataFrame(this, name, this.#options.signal, 'partitions'),
    };
  }

  select(...expressions: readonly string[]): DataFrame {
    validateExpressions('select', expressions);
    return this.#derive(`SELECT ${expressions.join(', ')} FROM ${this.#source()}`);
  }

  filter(condition: string): DataFrame {
    validateExpression('filter', condition);
    // Only combine simple, unqualified comparisons. SQL still binds the
    // expressions, validates types and decides whether to push them down.
    const shape = this.#shape;
    if (shape && (shape.kind === 'filtered' || shape.kind === 'table' && this.#sourceCount) &&
        this.session._useProviderCounts && simplePredicate(condition)) {
      const predicate = shape.kind === 'filtered' ? `${shape.predicate} AND ${condition}` : condition;
      const filtered = { kind: 'filtered', name: shape.name, predicate } as const;
      return this.#derive(`SELECT * FROM ${filteredInput(filtered, '_spark_dataframe_source')}`, filtered);
    }
    return this.#derive(`SELECT * FROM ${this.#source()} WHERE ${condition}`);
  }

  where(condition: string): DataFrame {
    return this.filter(condition);
  }

  orderBy(...expressions: readonly string[]): DataFrame {
    validateExpressions('orderBy', expressions);
    return this.#derive(
      `SELECT * FROM ${this.#source()} ORDER BY ${expressions.join(', ')}`,
      expressions.every(simpleOrdering) ? { kind: 'ordered' } : undefined,
    );
  }

  limit(count: number): DataFrame {
    if (!Number.isSafeInteger(count) || count < 0) {
      throw invalidArgument('limit() requires a non-negative safe integer');
    }
    // Keep ORDER BY and its first LIMIT in one plan so the provider can
    // send just the best rows. A later limit still wraps this entire query.
    if (this.#shape?.kind === 'ordered') { return this.#derive(`${this.#query}\nLIMIT ${count}`); }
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
    return this._groupedQuery(expressions.join(', '), '', '_spark_dataframe_source');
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
    return this.#collectRows(await this.#openStream());
  }

  async #collectRows(stream: QueryStream): Promise<SqlRow[]> {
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
    if (this.#sourceCount) return this.#sourceCount(this.#readOptions());
    if (this.#shape?.kind === 'filtered') {
      const [row] = await this.agg('COUNT(*)').collect();
      return row![0] as bigint;
    }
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
    // Read the columns and rows from one snapshot of a live source.
    const stream = await this.limit(count).#openStream();
    const columns = stream.columns;
    const rows = await this.#collectRows(stream);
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
  asTableProvider(columns: readonly IcebergColumn[]): TableProvider {
    const dataFrame = this;
    const registered = new Map(columns.map(column => [identifierKey(column.name), column]));
    return {
      columns,
      async *scan(request) {
        const requested = request.columns.map(({ name }) => {
          const column = registered.get(identifierKey(name));
          if (!column) throw invalidArgument(`Unknown DataFrame column ${name}`);
          return column;
        });
        yield* dataFrame.#readBatches({ signal: request.signal }, requested);
      },
    };
  }

  /** @internal */
  _groupedQuery(selection: string, grouping: string, alias = '_spark_group_source'): DataFrame {
    const input = this.#shape?.kind === 'filtered' ? filteredInput(this.#shape, alias) : this.#source(alias);
    return this.#derive(`SELECT ${selection} FROM ${input}${grouping}`);
  }

  #derive(query: string, shape?: FrameShape): DataFrame {
    this.session._assertActive();
    return new DataFrame(this.session, query, this.#options, this.#sqlSession, undefined, shape);
  }

  #source(alias = '_spark_dataframe_source'): string {
    const input = this.#shape?.kind === 'table'
      ? quoteIdentifier(this.#shape.name) : subquery(this.#query);
    return `${input} AS ${quoteIdentifier(alias)}`;
  }

  /** Read rows lazily and close the query when the consumer stops. */
  async *toLocalIterator(signal?: AbortSignal): AsyncGenerator<SqlRow, void, unknown> {
    const stream = await this.#openStream(signal);
    yield* stream.rows;
  }

  /** Borrow each batch until the next read, or request an owned copy. */
  toColumnBatches(
    options: ResultBatchOptions & { signal?: AbortSignal | undefined } = {},
  ): AsyncGenerator<ColumnBatch, void, unknown> {
    return this.#readBatches(options);
  }

  async *#readBatches(
    options: ResultBatchOptions & { signal?: AbortSignal | undefined },
    requested?: readonly IcebergColumn[],
  ): AsyncGenerator<ColumnBatch, void, unknown> {
    const queryOptions = this.#readOptions(options.signal);
    const sql: SqlSession & {
      streamBatches?(query: string, options: QueryExecutionOptions & ResultBatchOptions):
        Promise<{ columns: readonly IcebergColumn[]; batches: AsyncIterable<ColumnBatch> }>;
    } = await this.#resolveSession(queryOptions.signal);
    const { batchSize, copy } = options;
    const stream = sql.streamBatches
      ? await sql.streamBatches(this.#query, { ...queryOptions, batchSize, copy })
      : await sql.stream(this.#query, queryOptions);
    let projection: number[] | undefined;
    try {
      if (requested) projection = frameProjection(stream.columns, requested);
    } catch (error) {
      if ('batches' in stream) await stream.batches[Symbol.asyncIterator]().return?.();
      else await closeRows(stream);
      throw error;
    }
    const batches = 'batches' in stream ? stream.batches : streamResultBatches<SqlValue>({
      width: stream.columns.length, rows: () => stream.rows,
    }, options, queryOptions.signal);
    if (!projection) {
      yield* batches;
      return;
    }
    for await (const batch of batches) yield projectColumns(batch, projection);
  }

  #resolveSession(signal?: AbortSignal) {
    return typeof this.#sqlSession === 'function' ? this.#sqlSession(signal) : this.#sqlSession;
  }

  async #openStream(signal?: AbortSignal): Promise<QueryStream> {
    const options = this.#readOptions(signal);
    const session = await this.#resolveSession(options.signal);
    return session.stream(this.#query, options);
  }

  #readOptions(signal?: AbortSignal): QueryExecutionOptions {
    const signals = [this.#options.signal, signal]
      .filter((item): item is AbortSignal => item !== undefined);
    const effectiveSignal = signals.length > 1
      ? AbortSignal.any(signals)
      : signals[0];
    // Reading the property reports a stopped session.
    void this.session.sqlSession;
    return {
      ...this.#options,
      ...(effectiveSignal === undefined ? {} : { signal: effectiveSignal }),
    };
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

  sum(...columns: readonly string[]): DataFrame {
    validateExpressions('sum', columns);
    return this.agg(...columns.map(name =>
      `SUM(${quoteIdentifier(name)}) AS ${quoteIdentifier(`sum(${name})`)}`));
  }

  agg(...aggregates: readonly string[]): DataFrame {
    validateExpressions('agg', aggregates);
    const selection = [...this.#expressions, ...aggregates].join(', ');
    const grouping = this.#expressions.length === 0
      ? ''
      : ` GROUP BY ${this.#expressions.join(', ')}`;
    return this.#dataFrame._groupedQuery(selection, grouping);
  }
}

function simplePredicate(condition: string): boolean {
  return condition.trim().split(/\s+AND\s+/iu).every(term =>
    /^(?:true|false|[a-z_]\w*(?:\s*(?:[<>]=?|=)\s*[+-]?\d+|\s+is\s+(?:not\s+)?null))$/iu.test(term));
}

function simpleOrdering(expression: string): boolean {
  return /^(?:[a-z_]\w*|`(?:[^`]|``)+`)(?:\s+(?:asc|desc))?(?:\s+nulls\s+(?:first|last))?(?:\s*--[^\n]*)?$/iu
    .test(expression.trim());
}

function filteredInput({ name, predicate }: { name: string; predicate: string }, alias: string): string {
  return `${quoteIdentifier(name)} AS ${quoteIdentifier(alias)} WHERE ${predicate}`;
}

function validateExpressions(name: string, expressions: readonly string[]): void {
  if (expressions.length === 0) {
    throw invalidArgument(`${name}() requires at least one expression`);
  }
  for (const expression of expressions) { validateExpression(name, expression); }
}

function validateExpression(name: string, expression: string): void {
  if (expression.trim().length === 0) {
    throw invalidArgument(`${name}() expressions must not be empty`);
  }
}

/**
 * Puts a query in parentheses. A comment at its end must not hide the closing
 * one, and a final semicolon is not allowed inside.
 */
function subquery(query: string): string {
  const tokens = /'(?:[^'\\]|\\[^]|'')*'|"(?:[^"\\]|\\[^]|"")*"|`(?:[^`]|``)*`|--[^\n]*|\/\*[^]*?\*\/|\s+|[^]/gu;
  let last: { readonly text: string; readonly index: number } | undefined;
  for (const { 0: text, index } of query.matchAll(tokens)) {
    if (!/^(?:--|\/\*|\s)/u.test(text)) last = { text, index };
  }
  const end = last?.text === ';' ? last.index : query.length;
  return `(${query.slice(0, end)}\n)`;
}

function quoteIdentifier(value: string): string {
  return `\`${value.replaceAll('`', '``')}\``;
}

async function closeRows(stream: QueryStream): Promise<void> {
  const iterator = stream.rows[Symbol.asyncIterator]();
  await iterator.return?.();
}

function formatValue(value: unknown): string {
  if (value === null || value === undefined) return 'null';
  if (typeof value !== 'object') return String(value);
  if ('kind' in value) {
    const formatted = formatSqlValue(value as Extract<SqlValue, { readonly kind: string }>);
    if (formatted !== undefined) return formatted;
  }
  try {
    return JSON.stringify(value, (_key, item: unknown) =>
      typeof item === 'bigint' ? item.toString() : item) ?? String(value);
  } catch {
    return String(value);
  }
}

/** Formats a SQL value the way Spark's show() prints it. */
function formatSqlValue(
  value: Extract<SqlValue, { readonly kind: string }>,
): string | undefined {
  switch (value.kind) {
    case 'decimal': return formatDecimal(value);
    case 'date': return formatDate(value);
    case 'timestamp': return formatTimestamp(value).replace('T', ' ');
    case 'interval': return formatInterval(value);
    case 'time': return formatTime(value.microseconds);
    case 'binary': return `[${Array.from(value.bytes, (byte) =>
      byte.toString(16).toUpperCase().padStart(2, '0')).join(' ')}]`;
    case 'list': return `[${value.elements.map(formatValue).join(', ')}]`;
    case 'struct': return `{${Object.values(value.fields).map(formatValue).join(', ')}}`;
    case 'map': return `{${value.entries.map(([key, item]) =>
      `${formatValue(key)} -> ${formatValue(item)}`).join(', ')}}`;
    default: return undefined;
  }
}

function formatTime(microseconds: bigint): string {
  const pad = (value: bigint, width = 2): string => value.toString().padStart(width, '0');
  const seconds = microseconds / 1_000_000n;
  const fraction = pad(microseconds % 1_000_000n, 6).replace(/0+$/u, '');
  return `${pad(seconds / 3_600n)}:${pad(seconds / 60n % 60n)}:${pad(seconds % 60n)}` +
    (fraction === '' ? '' : `.${fraction}`);
}
