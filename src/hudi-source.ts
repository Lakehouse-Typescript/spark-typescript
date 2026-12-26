import { createTable, openTable, type HudiType, type Predicate } from 'hudi-typescript';
import { icebergSource, type IcebergFieldType, type IcebergPredicate, type TableProviderWithCapabilities } from 'spark-sql';
import { invalidArgument } from './errors.js';
import { checkOptions, matchColumns, objects, type WriteRequest } from './frame-writer.js';
import { fieldType, hudiType } from './frame-values.js';

export interface HudiReadOptions {
  readonly queryType?: 'snapshot' | 'read_optimized' | 'incremental';
  readonly beginInstantTime?: string | Date;
  readonly endInstantTime?: string | Date;
  readonly batchSize?: number;
}

function sqlType(type: HudiType): IcebergFieldType {
  if (typeof type === 'string') {
    switch (type) {
      case 'timestamp': case 'timestamp_millis': return 'timestamptz';
      case 'timestamp_ntz': case 'timestamp_ntz_millis': return 'timestamp';
      case 'string': case 'int': case 'long': case 'boolean': case 'binary': case 'float': case 'double': case 'date': return type;
      case 'uuid': return 'string';
      default: throw invalidArgument('Unsupported Hudi SQL type: ' + type);
    }
  }
  switch (type.type) {
    case 'decimal': return `decimal(${type.precision},${type.scale})`;
    case 'struct': return {type: 'struct', fields: type.fields.map(f => ({name: f.name, required: !f.nullable, type: sqlType(f.type)}))};
    case 'array': return {type: 'list', element: sqlType(type.element), 'element-required': !type.elementNullable};
    case 'map': return {type: 'map', key: 'string', value: sqlType(type.value), 'value-required': !type.valueNullable};
    case 'fixed': return 'binary';
    case 'enum': return 'string';
    default: throw invalidArgument('Unsupported Hudi SQL type: ' + type.type);
  }
}

function readValue(type: HudiType, value: unknown): unknown {
  if (value === null) return null;
  if (type === 'date') return Date.parse(String(value) + 'T00:00:00Z') / 86400000;
  if (type === 'timestamp_millis' || type === 'timestamp_ntz_millis') return BigInt(value as bigint) * 1000n;
  if (typeof type !== 'string') {
    if (type.type === 'array' && Array.isArray(value)) return value.map(v => readValue(type.element, v));
    if (type.type === 'map' && value instanceof Map) return new Map(Array.from(value, ([k, v]) => [k, readValue(type.value, v)]));
    if (type.type === 'struct') return Object.fromEntries(type.fields.map(f => [f.name, readValue(f.type, (value as Record<string, unknown>)[f.name])]));
  }
  return value;
}

function filter(where: IcebergPredicate | undefined, fields: Map<string, HudiType>): Predicate | undefined {
  if (!where || where.op === 'runtime') return;
  if ('predicates' in where) {
    const predicates = where.predicates.flatMap(p => filter(p, fields) ?? []);
    if (!predicates.length || (where.op === 'or' && predicates.length !== where.predicates.length)) return;
    return {op: where.op, predicates};
  }
  const [column] = where.column;
  if (!column || where.column.length !== 1 || column.includes('.') ||
      !['string', 'int', 'long', 'boolean'].includes(String(fields.get(column)))) return;
  return {...where, column};
}

export async function hudiSource(path: string, options: HudiReadOptions, signal: AbortSignal): Promise<TableProviderWithCapabilities> {
  const {queryType = 'snapshot', beginInstantTime, endInstantTime, batchSize = 4096} = options;
  if (!['snapshot', 'read_optimized', 'incremental'].includes(queryType) ||
      (queryType === 'incremental' ? !beginInstantTime : beginInstantTime !== undefined || endInstantTime !== undefined)) {
    throw invalidArgument('Hudi incremental reads require beginInstantTime and allow endInstantTime');
  }
  if (!Number.isSafeInteger(batchSize) || batchSize < 1) throw invalidArgument('Invalid Hudi batch size');
  const table = await openTable(path, {signal, ...(endInstantTime && {asOf: endInstantTime})});
  const fields = new Map(table.schema.fields.map(f => [f.name, f.type]));
  const provider = icebergSource({
    async *scanColumns(request) {
      const active = request.signal ? AbortSignal.any([signal, request.signal]) : signal;
      const where = filter(request.where, fields);
      for await (const batch of table.scanColumnar({
        columns: request.columns, signal: active, batchSize, ...(where && {where}),
        mode: queryType === 'read_optimized' ? 'read-optimized' : 'snapshot',
        ...(beginInstantTime && {since: beginInstantTime}),
      })) {
        active.throwIfAborted();
        const columns = Object.fromEntries(request.columns.map(name => {
          const type = fields.get(name)!;
          const vector = batch.columns[name]!;
          if (type === 'date' || type === 'timestamp_millis' || type === 'timestamp_ntz_millis' || typeof type === 'object') {
            return [name, Array.from(vector, value => readValue(type, value))];
          }
          return [name, vector];
        }));
        yield {rowCount: batch.rowCount, columns};
      }
    },
  }, { fields: table.schema.fields.map(f => ({name: f.name, type: sqlType(f.type), required: !f.nullable})) });
  return {columns: provider.columns, scan: request => provider.scan(request),
    supportsPredicatePushdown: true, exactColumnPredicates: false} satisfies import('spark-sql').TableProviderWithCapabilities;
}

export async function writeHudi(request: WriteRequest) {
  const { options, path, signal, partitions, exists, overwrite, columns } = request;
  const prefix = 'hoodie.datasource.write.';
  checkOptions(request, ['operation', 'recordkey', 'orderingfields', 'tabletype', 'hoodie.table.name',
    ...['operation', 'recordkey.field', 'precombine.field', 'table.type', 'partitionpath.field'].map(k => prefix + k)]);
  const option = (key: string, suffix: string) => options.get(key) ?? options.get(prefix + suffix);
  const split = (text?: string) => text?.split(',').map(s => s.trim());
  const recordKey = split(option('recordkey', 'recordkey.field'));
  const orderingFields = split(option('orderingfields', 'precombine.field'));
  const partitionBy = split(options.get(prefix + 'partitionpath.field')) ?? partitions;
  if (partitions.length) matchColumns(partitions, partitionBy, 'partitions');
  const operation = option('operation', 'operation')?.toLowerCase() ?? (overwrite ? 'insert_overwrite_table' : 'upsert');
  if (!['insert', 'bulk_insert', 'upsert', 'delete', 'insert_overwrite', 'insert_overwrite_table'].includes(operation)) {
    throw invalidArgument('Unsupported Hudi operation: ' + operation);
  }
  if (overwrite && !operation.startsWith('insert_overwrite')) throw invalidArgument('Choose a Hudi overwrite operation');
  const type = option('tabletype', 'table.type')?.toLowerCase().replaceAll('_', '-');
  if (type !== undefined && type !== 'merge-on-read' && type !== 'copy-on-write') throw invalidArgument('Invalid Hudi table type');
  if (!exists && (!recordKey?.length || operation === 'delete')) throw invalidArgument('New Hudi tables require recordKey and a data write');
  const name = options.get('hoodie.table.name');
  const table = exists ? await openTable(path, {signal}) : await createTable(path, {
    type: 'struct', fields: columns.map(c => ({name: c.name, type: hudiType(fieldType(c)), nullable: c.nullable !== false})),
  }, {signal, partitionBy, ...(recordKey && {recordKey}), ...(orderingFields && {orderingFields}), ...(type && {type}), ...(name && {name})});
  if (recordKey) matchColumns(table.recordKey, recordKey, 'record keys');
  if (orderingFields) matchColumns(table.orderingFields, orderingFields, 'ordering fields');
  if (partitionBy.length) matchColumns(table.partitionBy, partitionBy, 'partitions');
  if (type && type !== table.type) throw invalidArgument('Hudi table type differs from destination');
  const destination = new Map(table.schema.fields.map(f => [f.name, f]));
  for (const column of columns) {
    const field = destination.get(column.name);
    if (!field) throw invalidArgument('Unknown Hudi field: ' + column.name);
    const type = fieldType(column);
    if (typeof type === 'string' && type !== sqlType(field.type) &&
        !(type === 'int' && field.type === 'long') && !(type === 'string' && field.type === 'uuid')) {
      throw invalidArgument('Incompatible Hudi field: ' + column.name);
    }
  }
  const missing = (operation === 'delete' ? table.recordKey : table.schema.fields.filter(f => !f.nullable).map(f => f.name))
    .find(name => !columns.some(column => column.name === name || name.startsWith(column.name + '.')));
  if (missing) throw invalidArgument('Missing Hudi field: ' + missing);
  const rows = objects(request);
  switch (operation) {
    case 'insert': case 'bulk_insert': await table.append(rows, {signal}); break;
    case 'upsert': await table.upsert(rows, {signal}); break;
    case 'delete': {
      const names = [...new Set([...table.recordKey, ...table.partitionBy].map(name => name.split('.')[0]!))];
      const keys: object[] = [];
      for await (const row of rows) {
        keys.push(Object.fromEntries(names.filter(name => Object.hasOwn(row, name)).map(name => [name, row[name]])));
      }
      await table.delete({ keys, signal });
      break;
    }
    case 'insert_overwrite': case 'insert_overwrite_table':
      await table.overwrite(rows, {signal, partitions: operation === 'insert_overwrite' ? 'written' : 'all'});
  }
}
