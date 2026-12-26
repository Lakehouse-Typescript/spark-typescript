import { mkdir, mkdtemp, readdir, rename, rm } from 'node:fs/promises';
import { basename, dirname, join } from 'node:path';
import { writableIcebergSource, type IcebergColumn, type IcebergMutationTable } from 'spark-sql';
import type { DataFrame } from './sql.js';
import { fieldType, nativeValue } from './frame-values.js';
import { invalidArgument } from './errors.js';

export type SaveMode = 'append' | 'overwrite' | 'ignore' | 'error' | 'errorifexists';
export type WriteOption = string | number | boolean | bigint;
export interface WriteRequest {
  frame: DataFrame;
  path: string;
  exists: boolean;
  overwrite: boolean;
  partitions: string[];
  columns: readonly IcebergColumn[];
  options: ReadonlyMap<string, string>;
  signal: AbortSignal;
}

export async function* objects({ frame, columns, signal }: WriteRequest, parquet = false) {
  for await (const batch of frame.toColumnBatches({ signal })) {
    for (let i = 0; i < batch.rowCount; i++) {
      signal.throwIfAborted();
      yield Object.fromEntries(columns.map(({name}, j) => [name, nativeValue(batch.vectors[j]!.get(i), parquet)]));
    }
  }
}

export function checkOptions(request: WriteRequest, supported: readonly string[]) {
  for (const key of request.options.keys()) {
    if (!supported.includes(key)) throw invalidArgument('Unsupported write option: ' + key);
  }
}

export function matchColumns(expected: readonly string[], given: readonly string[], label: string) {
  if (expected.length !== given.length || expected.some((name, i) => name !== given[i])) {
    throw invalidArgument('Destination ' + label + ' must match ' + expected.join(', '));
  }
}

async function iceberg(request: WriteRequest) {
  checkOptions(request, []);
  const { frame, path, exists, partitions, columns, signal, overwrite } = request;
  const [{ LocalTable }, { defineSchema, partitionBy, identity }] = await Promise.all([
    import('iceberg-typescript/table'), import('iceberg-typescript'),
  ]);
  const schema: import('iceberg-typescript').SchemaInput = defineSchema(columns.map(column => ({
    name: column.name, type: fieldType(column) as import('iceberg-typescript').TypeDefinition, required: column.nullable === false,
  })));
  const table = exists ? await LocalTable.open(path) : await LocalTable.create(path, schema, {
    signal, partitionSpec: partitionBy(schema, partitions.map(name => identity(name))),
  });
  if (exists && partitions.length) {
    const metadata = table.metadata;
    const spec = metadata['partition-specs']?.find(s => s['spec-id'] === metadata['default-spec-id']);
    const current = metadata.schemas?.find(s => s['schema-id'] === metadata['current-schema-id']);
    matchColumns(spec?.fields.map(f => f.transform === 'identity'
      ? current?.fields.find(c => c.id === f['source-id'])?.name ?? '' : '') ?? [], partitions, 'partitions');
  }
  const provider = writableIcebergSource(table as unknown as IcebergMutationTable);
  await frame.session._writeDataFrame(frame, path, signal, overwrite ? 'overwrite' : 'append', provider);
}

const markers = { delta: '_delta_log', hudi: '.hoodie', iceberg: 'metadata', parquet: '' } as const;

export class DataFrameWriter {
  #format = 'parquet';
  #mode = 'errorifexists';
  #options = new Map<string, string>();
  #partitions: string[] = [];

  /** @internal */
  constructor(private readonly frame: DataFrame, private readonly sourceSignal?: AbortSignal) {}

  format(name: string): this {
    this.#format = name.trim().toLowerCase();
    return this;
  }

  mode(mode: string): this {
    const selected = mode.trim().toLowerCase();
    if (!['error', 'errorifexists', 'append', 'overwrite', 'ignore'].includes(selected)) {
      throw invalidArgument('Unknown save mode: ' + mode);
    }
    this.#mode = selected;
    return this;
  }

  option(name: string, value: WriteOption): this {
    if (typeof value === 'number' && !Number.isFinite(value)) throw invalidArgument('Invalid value for ' + name);
    if (name.trim().toLowerCase() === 'txnversion' && typeof value === 'number' && !Number.isSafeInteger(value)) {
      throw invalidArgument('Use a bigint or decimal string for large Delta transaction versions');
    }
    this.#options.set(name.trim().toLowerCase(), String(value));
    return this;
  }

  options(values: Readonly<Record<string, WriteOption>>): this {
    for (const [key, value] of Object.entries(values)) this.option(key, value);
    return this;
  }

  partitionBy(...names: string[]): this {
    this.#partitions = names;
    return this;
  }

  async save(destination: string, controls: { signal?: AbortSignal } = {}): Promise<void> {
    const session = this.frame.session;
    session._assertWritable();
    const signal = session.sparkContext._outputSignal(this.sourceSignal && controls.signal
      ? AbortSignal.any([this.sourceSignal, controls.signal]) : this.sourceSignal ?? controls.signal);
    signal.throwIfAborted();
    const format = this.#format;
    const mode = this.#mode;
    const options = new Map(this.#options);
    const partitions = [...this.#partitions];
    if (!Object.hasOwn(markers, format)) throw invalidArgument('Unsupported DataFrame write format: ' + format);
    if (!destination.trim()) throw invalidArgument('A destination path is required');
    const path = session.sparkContext._location(destination);
    if (typeof path !== 'string') throw invalidArgument('Path writes require a local filesystem');
    const entries: string[] = await readdir(path).catch((error: NodeJS.ErrnoException) => {
      if (error.code === 'ENOENT') return [];
      throw error;
    });
    signal.throwIfAborted();
    const exists = entries.length > 0;
    if (exists && mode === 'ignore') return;
    if (exists && mode.startsWith('error')) throw invalidArgument('Destination already exists: ' + path);
    if (exists && format !== 'parquet' && !entries.includes(markers[format as keyof typeof markers])) {
      throw invalidArgument('Destination is not a ' + format + ' table');
    }
    const frame = await this.frame._bindForAction(signal);
    const columns = await frame.schema();
    const names = columns.map(c => c.name.toLowerCase());
    if (!names.length || new Set(names).size !== names.length) throw invalidArgument('Write requires unique DataFrame column names');
    if (new Set(partitions).size !== partitions.length || partitions.some(p => !columns.some(c => c.name === p))) {
      throw invalidArgument('Expected unique partition columns from the DataFrame');
    }
    signal.throwIfAborted();
    const request = { frame, path, columns, exists, overwrite: exists && mode === 'overwrite', signal, partitions, options };
    switch (format) {
      case 'delta':
      case 'hudi': {
        const write = format === 'delta' ? (await import('./delta-writer.js')).writeDelta
          : (await import('./hudi-source.js')).writeHudi;
        if (exists) return write(request);
        // Both logs store relative file names. Expose a new table only after the first write.
        if (format === 'hudi' && !options.has('hoodie.table.name')) options.set('hoodie.table.name', basename(path));
        await mkdir(dirname(path), {recursive: true});
        const staging = await mkdtemp(join(dirname(path), '.' + format + '-'));
        try {
          await write({...request, path: staging});
          signal.throwIfAborted();
          await rename(staging, path);
        } finally {
          await rm(staging, {recursive: true, force: true});
        }
        return;
      }
      case 'iceberg': return iceberg(request);
      case 'parquet': return (await import('./parquet-writer.js')).writeParquet(request);
    }
  }
}
