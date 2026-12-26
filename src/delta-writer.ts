import { createTable, DeltaTable, openTable, type DeltaSchema, type StreamingAppendOptions } from 'delta-typescript';
import { invalidArgument } from './errors.js';
import { checkOptions, matchColumns, type WriteRequest } from './frame-writer.js';
import { deltaType, fieldType, nativeValue } from './frame-values.js';

function settings({ options, signal, overwrite }: WriteRequest) {
  const appId = options.get('txnappid');
  const version = options.get('txnversion');
  if (appId !== undefined || version !== undefined) {
    if (!appId?.trim() || !version || !/^\d+$/.test(version) || BigInt(version) > 9223372036854775807n) {
      throw invalidArgument('Supply txnAppId and a non-negative signed 64-bit txnVersion together');
    }
    if (overwrite) throw invalidArgument('Delta transaction options require append mode');
  }
  const limits: Record<string, number> = {};
  for (const key of ['maxRowsPerFile', 'maxBufferedBytes', 'targetFileSizeBytes', 'maxActivePartitions', 'retries']) {
    const raw = options.get(key.toLowerCase());
    if (raw === undefined) continue;
    if (!/^\d+$/.test(raw) || !Number.isSafeInteger(Number(raw)) || (key !== 'retries' && Number(raw) === 0)) {
      throw invalidArgument('Invalid Delta option: ' + key);
    }
    limits[key] = Number(raw);
  }
  return { signal, ...limits, ...(appId && version && { transaction: { appId, version: BigInt(version) } }) };
}

function checkSchema(schema: DeltaSchema, input: DeltaSchema) {
  for (const source of input.fields) {
    const target = schema.fields.find(field => field.name === source.name);
    if (!target) throw invalidArgument('Unknown Delta column: ' + source.name);
    const from = source.type, to = target.type;
    if (typeof from === 'object' && typeof to === 'object' && from.type === to.type) continue;
    if (from !== to && !(from === 'integer' && ['long', 'short', 'byte'].includes(String(to))) &&
        !(from === 'double' && to === 'float') && !(String(from).startsWith('decimal(') && String(to).startsWith('decimal('))) {
      throw invalidArgument('Incompatible Delta column: ' + source.name);
    }
  }
  for (const field of schema.fields) {
    if (!field.nullable && !input.fields.some(f => f.name === field.name) &&
        !['delta.generationExpression', 'delta.identity.start', 'CURRENT_DEFAULT'].some(k => Object.hasOwn(field.metadata, k))) {
      throw invalidArgument('Missing Delta column: ' + field.name);
    }
  }
}

async function* deltaBatches({ frame, columns, signal }: WriteRequest, borrowed: boolean) {
  for await (const { rowCount, vectors } of frame.toColumnBatches({ signal })) {
    const entries = columns.map(({ name }, i) => {
      const get = (row: number) => nativeValue(vectors[i]!.get(row));
      return [name, borrowed ? { length: rowCount, get } : Array.from({ length: rowCount }, (_, row) => get(row))] as const;
    });
    yield { rowCount, columns: Object.fromEntries(entries) };
  }
}

type Stream = ReturnType<typeof deltaBatches>;
type StreamingTable = { overwriteBatches(input: Stream, options: StreamingAppendOptions): Promise<unknown>;
  appendBatches(input: Stream, options: StreamingAppendOptions): Promise<unknown> };

export async function writeDelta(request: WriteRequest) {
  checkOptions(request, ['txnappid', 'txnversion', 'maxrowsperfile', 'maxbufferedbytes', 'targetfilesizebytes', 'maxactivepartitions', 'retries']);
  const { path, columns, partitions, exists, overwrite, signal } = request;
  const options = settings(request);
  const schema: DeltaSchema = {type: 'struct', fields: columns.map(column => ({
    name: column.name, type: deltaType(fieldType(column)), nullable: column.nullable !== false, metadata: {},
  }))};
  // Preserve SQL expression names such as sum(amount) with physical column mapping.
  const mapping = columns.some(c => /[ ,;{}()\n\t=]/.test(c.name) || c.name === '__proto__')
    ? {columnMapping: 'name' as const} : {};
  const streaming = 'overwriteBatches' in DeltaTable.prototype;
  const batches = deltaBatches(request, streaming);
  signal.throwIfAborted();
  if (!exists && streaming) {
    const create = { ...options, ...mapping, partitionBy: partitions, batches };
    await createTable(path, schema, create);
    return;
  }
  if (!streaming && ['maxbufferedbytes', 'targetfilesizebytes', 'maxactivepartitions', 'retries'].some(k => request.options.has(k))) {
    throw invalidArgument('Delta buffering and retries require a provider with overwriteBatches');
  }
  const table = exists ? await openTable(path) : await createTable(path, schema, { ...mapping, partitionBy: partitions, signal });
  if (partitions.length) matchColumns(table.metadata.partitionColumns, partitions, 'partitions');
  checkSchema(table.schema, schema);
  if (streaming) {
    const sink = table as unknown as StreamingTable;
    if (overwrite) await sink.overwriteBatches(batches, options);
    else await sink.appendBatches(batches, options);
  } else if (!overwrite) {
    // Earlier providers accept only indexed columns.
    await table.appendBatches(batches as AsyncGenerator<import('delta-typescript').ColumnarBatch, void, unknown>, options);
  } else {
    // Keep the legacy fallback bounded and publish only through Delta's atomic overwrite.
    const data = Object.fromEntries(columns.map(c => [c.name, [] as unknown[]]));
    let rowCount = 0;
    for await (const batch of batches) {
      rowCount += batch.rowCount;
      if (rowCount > 100_000) throw invalidArgument('Large overwrites require Delta with overwriteBatches');
      for (const [name, vector] of Object.entries(batch.columns)) {
        for (const value of vector as unknown[]) data[name]!.push(value);
      }
    }
    await table.overwrite({rowCount, columns: data}, options);
  }
}
