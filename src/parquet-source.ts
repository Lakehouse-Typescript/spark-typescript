import { open, readdir, stat } from 'node:fs/promises';
import { join } from 'node:path';
import { isDeepStrictEqual } from 'node:util';
import { INTERNAL_FACTORY_TOKEN } from './internal.js';
import { fileRows } from './execution/file-blocks.js';
import { visibleInputName, visibleInputPath } from './file-system.js';
import * as parquet from 'parquet-typescript';
import { parquetFooter, parquetReadLayout, parquetSchema, type parquetTypes } from 'parquet-typescript/internal';
import type { IcebergField, IcebergFieldType, IcebergScanTable } from 'spark-sql';
import type { SparkContext } from './context.js';
import { invalidArgument } from './errors.js';

type Node = parquetTypes.SchemaTree;

function fieldType(node: Node): IcebergFieldType {
  const annotation = node.element.logical_type?.type ?? node.element.converted_type;
  switch (annotation) {
    case 'LIST': {
      const element = parquetSchema.parquetListElement(node);
      if (!element) throw invalidArgument('Missing Parquet list element');
      return { type: 'list', element: fieldType(element),
        'element-required': element.element.repetition_type !== 'OPTIONAL' };
    }
    case 'MAP': {
      const [key, value] = node.children[0]?.children ?? [];
      if (!key || !value) throw invalidArgument('Missing Parquet map fields');
      return { type: 'map', key: fieldType(key), value: fieldType(value),
        'value-required': value.element.repetition_type === 'REQUIRED' };
    }
    case 'ENUM':
    case 'JSON': return 'string';
    case 'BSON': return 'binary';
    case 'GEOMETRY': return 'geometry';
    case 'GEOGRAPHY': return 'geography';
    case 'VARIANT': return 'variant';
  }
  if (!node.element.type && !annotation) return { type: 'struct', fields: node.children.map(field) };
  return node.element.type === 'INT96' ? 'timestamp' : parquetReadLayout.storedParquetPrimitive(node);
}

function field(node: Node): IcebergField {
  return { name: node.element.name, required: node.element.repetition_type === 'REQUIRED', type: fieldType(node) };
}

async function openRanges(context: SparkContext, path: string, signal: AbortSignal) {
  signal.throwIfAborted();
  const location = context._location(path);
  const handle = typeof location === 'string' ? await open(location, 'r') : undefined;
  const close = async () => { await handle?.close(); };
  try {
    const size = typeof location === 'string' ? (await handle!.stat()).size :
      await location.fs.size?.(location.path, signal);
    if (size === undefined || (typeof location !== 'string' && !location.fs.readRange)) {
      throw invalidArgument('Parquet filesystems require size and readRange');
    }
    if (!Number.isSafeInteger(size) || size < 0) throw invalidArgument('Invalid Parquet file size');
    return {
      size, close,
      async read(offset: number, length: number, requestSignal?: AbortSignal) {
        const active = requestSignal ? AbortSignal.any([signal, requestSignal]) : signal;
        active.throwIfAborted();
        if (!Number.isSafeInteger(offset) || !Number.isSafeInteger(length) ||
            offset < 0 || length < 0 || length > size - offset) throw invalidArgument('Invalid Parquet byte range');
        const bytes = Buffer.allocUnsafe(length);
        let position = 0;
        if (typeof location === 'string') {
          while (position < length) {
            active.throwIfAborted();
            const { bytesRead } = await handle!.read(bytes, position, length - position, offset + position);
            if (!bytesRead) break;
            position += bytesRead;
          }
        } else {
          for await (const chunk of location.fs.readRange!(location.path, offset, offset + length, active)) {
            active.throwIfAborted();
            if (chunk.length > length - position) throw invalidArgument('Oversized Parquet range response');
            bytes.set(chunk, position);
            position += chunk.length;
          }
        }
        active.throwIfAborted();
        if (position !== length) throw invalidArgument('Incomplete Parquet range response');
        return bytes;
      },
    };
  } catch (error) {
    await close();
    throw error;
  }
}

interface FilePlan {
  path: string;
  size: number;
  count: bigint;
  fields: IcebergField[];
}

async function* pathsFor(context: SparkContext, paths: readonly string[], signal: AbortSignal): AsyncGenerator<string> {
  for (const path of paths) {
    signal.throwIfAborted();
    const location = context._location(path);
    if (typeof location === 'string' && (await stat(location)).isDirectory()) {
      const entries = await readdir(location, { withFileTypes: true });
      // Include the separator in the sort key so east-west/ precedes east/.
      const names: string[] = [];
      for (const entry of entries) {
        if (entry.isDirectory() && entry.name.includes('=')) names.push(entry.name + '/');
        else if (entry.isFile() && visibleInputName(entry.name) && /\.parquet$/i.test(entry.name)) names.push(entry.name);
      }
      for (const name of names.sort()) {
        const child = join(location, name);
        if (name.endsWith('/')) yield* pathsFor(context, [child], signal);
        else yield child;
      }
    } else if (typeof location !== 'string' && path.endsWith('/')) {
      const entries = await location.fs.list(location.path, signal, { includePartitionDirectories: true });
      const prefix = location.path === '/' ? '/' : location.path + '/';
      yield* entries.filter(entry => /\.parquet$/i.test(entry) &&
        visibleInputPath(entry.startsWith(prefix) ? entry.slice(prefix.length) : entry, true))
        .map(entry => location.root + entry).sort();
    } else {
      yield path;
    }
  }
}

async function describe(context: SparkContext, path: string, signal: AbortSignal): Promise<FilePlan> {
  const file = await openRanges(context, path, signal);
  try {
    const provider: typeof parquet & {
      readParquetLayout?: (input: typeof file, options: { signal: AbortSignal }) =>
        Promise<{ metadata: parquetTypes.FileMetaData; tree: Node }>;
    } = parquet;
    const layout = await provider.readParquetLayout?.(file, { signal });
    // Earlier providers return the footer separately from its physical schema.
    const { metadata } = layout ?? await parquetFooter.readParquetFooter(file, undefined, 8, true, false);
    const fields = (layout?.tree ?? parquetSchema.parquetSchema(metadata)).children.map(field);
    return { path, size: file.size, count: metadata.num_rows, fields };
  } finally {
    await file.close();
  }
}

async function* scanFiles(context: SparkContext, files: FilePlan[], columns: readonly string[], signal: AbortSignal) {
  for (let start = 0; start < files.length;) {
    const file = files[start]!;
    if (!context._usesWorkerReads(file.path)) {
      const input = await openRanges(context, file.path, signal);
      try {
        for await (const row of parquet.streamParquet(input, { columns, signal })) {
          signal.throwIfAborted();
          yield columns.map(name => row[name]);
        }
      } finally {
        await input.close();
      }
      start++;
      continue;
    }
    let end = start + 1;
    while (end < files.length && context._usesWorkerReads(files[end]!.path)) end++;
    const group = files.slice(start, end);
    const partitions = context._createRDD<unknown[]>(
      INTERNAL_FACTORY_TOKEN, 'ParquetFileRDD', group.length, [],
      () => { throw invalidArgument('Parquet worker scan requires a remote context'); },
      async outputPartitionId => {
        const file = group[outputPartitionId]!;
        return {
          source: { kind: 'files', format: 'parquet', uris: [file.path], columns, size: file.size, outputPartitionId },
          operations: [],
        };
      },
    );
    yield* fileRows(partitions, signal);
    start = end;
  }
}

export async function parquetSource(context: SparkContext, paths: readonly string[], signal?: AbortSignal) {
  const active = context._outputSignal(signal);
  const files: FilePlan[] = [];
  let count = 0n;
  for await (const path of pathsFor(context, paths, active)) {
    const file = await describe(context, path, active);
    const first = files[0];
    if (first) {
      const byName = new Map(file.fields.map(column => [column.name, column]));
      if (byName.size !== first.fields.length || first.fields.some(column =>
        !isDeepStrictEqual(column.type, byName.get(column.name)?.type))) {
        throw invalidArgument('Incompatible Parquet schema in ' + path);
      }
      first.fields = first.fields.map(column => column.required && !byName.get(column.name)?.required
        ? { ...column, required: false } : column);
    }
    count += file.count;
    files.push(file);
  }
  if (!files.length) throw invalidArgument('No Parquet files found');
  const table: IcebergScanTable = {
    schema: { fields: files[0]!.fields },
    async *scanColumns({ columns, signal: querySignal }) {
      const scanSignal = querySignal ? AbortSignal.any([active, querySignal]) : active;
      const batch = () => Object.fromEntries(columns.map(name => [name, [] as unknown[]]));
      let values = batch();
      let rowCount = 0;
      for await (const row of scanFiles(context, files, columns, scanSignal)) {
        for (const [i, name] of columns.entries()) values[name]!.push(row[i]);
        if (++rowCount === 4096) {
          yield { rowCount, columns: values };
          values = batch();
          rowCount = 0;
        }
      }
      if (rowCount) yield { rowCount, columns: values };
    },
  };
  return { table, count };
}
