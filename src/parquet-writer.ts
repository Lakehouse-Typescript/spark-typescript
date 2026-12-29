import { randomUUID } from 'node:crypto';
import { mkdir, mkdtemp, readdir, rename, rm, writeFile } from 'node:fs/promises';
import { dirname, join, relative, resolve } from 'node:path';
import { writeParquet as encode, type ParquetWriteOptions } from 'parquet-typescript';
import { invalidArgument } from './errors.js';
import { parquetSource } from './parquet-source.js';
import { fieldType } from './frame-values.js';
import { checkOptions, objects, type WriteRequest } from './frame-writer.js';

function escapeAscii(char: string): string {
  return '%' + char.charCodeAt(0).toString(16).toUpperCase().padStart(2, '0');
}

// Spark decodes each %XX as one character, so keep Unicode intact and escape reserved ASCII.
function escapePartitionName(value: string): string {
  const escaped = value.replace(/[\x00-\x1f\x7f"#%'*/:=?[\]\\^{]/g, escapeAscii);
  return process.platform === 'win32' ? escaped.replace(/[ <>|]/g, escapeAscii) : escaped;
}

async function checkDirectory(path: string): Promise<void> {
  for (const entry of await readdir(path, {withFileTypes: true})) {
    if (entry.isDirectory() && /^[^=]+=/.test(entry.name)) await checkDirectory(join(path, entry.name));
    else if (!entry.isFile() || !/^part-.*\.parquet$/.test(entry.name)) {
      throw invalidArgument('Parquet writes require a dedicated dataset directory');
    }
  }
}

export async function writeParquet(request: WriteRequest) {
  checkOptions(request, ['compression', 'maxrowsperfile']);
  const { columns, partitions, signal, options, overwrite, exists } = request;
  const compression = options.get('compression')?.toLowerCase() ?? 'snappy';
  if (!['snappy', 'gzip', 'zstd', 'brotli', 'lz4', 'lz4_raw', 'uncompressed'].includes(compression)) {
    throw invalidArgument('Unsupported Parquet compression: ' + compression);
  }
  const limit = Number(options.get('maxrowsperfile') ?? 100_000);
  if (!Number.isSafeInteger(limit) || limit < 1) throw invalidArgument('Invalid maxRowsPerFile');
  const schema = columns.map(column => ({name: column.name, type: fieldType(column), required: column.nullable === false}));
  const keys = partitions.map(name => ({name, prefix: escapePartitionName(name) + '='}));
  const path = resolve(request.path);
  if (exists) await checkDirectory(path);
  await mkdir(dirname(path), {recursive: true});
  const staging = await mkdtemp(join(dirname(path), '.parquet-'));
  const files: string[] = [];
  const groups = new Map<string, Record<string, unknown>[]>();
  let buffered = 0;
  async function flush(folder: string) {
    const rows = groups.get(folder)!;
    signal.throwIfAborted();
    await mkdir(join(staging, folder), {recursive: true});
    const file = join(staging, folder, 'part-' + randomUUID() + '.parquet');
    const bytes = encode(schema, rows, {compression: compression as ParquetWriteOptions['compression'] & string});
    await writeFile(file, bytes, {signal, flag: 'wx'});
    files.push(relative(staging, file));
    groups.delete(folder);
    buffered -= rows.length;
  }
  try {
    for await (const row of objects(request, true)) {
      const folder = keys.map(({name, prefix}) =>
        prefix + escapePartitionName(String(row[name] ?? '') || '__HIVE_DEFAULT_PARTITION__')).join('/');
      let rows = groups.get(folder);
      if (!rows) groups.set(folder, rows = []);
      rows.push(row);
      buffered++;
      if (rows.length >= limit) await flush(folder);
      if (groups.size >= 128 || buffered >= limit) await flush(groups.keys().next().value!);
    }
    if (!groups.size && !files.length) groups.set('', []);
    for (const key of groups.keys()) await flush(key);
    signal.throwIfAborted();
    if (!exists) return await rename(staging, path);
    if (overwrite) {
      const backup = staging + '-previous';
      await rename(path, backup);
      try {
        await checkDirectory(backup);
        await rename(staging, path);
      } catch (error) {
        await rename(backup, path);
        throw error;
      }
      await rm(backup, { recursive: true });
    } else {
      // Validate every staged footer before publishing any part of the append.
      await parquetSource(request.frame.session.sparkContext, [path, staging], signal);
      signal.throwIfAborted();
      for (const file of files) {
        await mkdir(dirname(join(path, file)), {recursive: true});
        await rename(join(staging, file), join(path, file));
      }
    }
  } finally {
    await rm(staging, {recursive: true, force: true});
  }
}
