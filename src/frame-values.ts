import { formatDate, formatDecimal, type IcebergColumn, type IcebergFieldType, type SqlValue } from 'spark-sql';
import type { DeltaType } from 'delta-typescript';
import type { HudiType } from 'hudi-typescript';
import type { ParquetType } from 'parquet-typescript';
import { invalidArgument } from './errors.js';

export function fieldType(column: IcebergColumn): ParquetType {
  if (column.icebergFieldType) return storageType(column.icebergFieldType);
  if (column.type === 'integer') return 'int';
  if (column.type === 'bigint') return 'long';
  if (column.type === 'double' && column.icebergType === 'float') return 'float';
  return storageType(column.icebergType ?? column.type);
}

function storageType(type: IcebergFieldType): ParquetType {
  if (typeof type !== 'string') {
    if ('fields' in type) return {type: 'struct', fields: type.fields.map(f =>
      ({name: f.name, type: storageType(f.type), required: f.required === true}))};
    if ('element' in type) return {type: 'list', element: storageType(type.element), elementRequired: !!type['element-required']};
    if ('key' in type) return {type: 'map', key: storageType(type.key), value: storageType(type.value), valueRequired: !!type['value-required']};
    return storageType(type.type);
  }
  switch (type) {
    case 'int': case 'long': case 'boolean': case 'float': case 'double': case 'string':
    case 'date': case 'binary': case 'timestamp': case 'timestamptz': return type;
  }
  const decimal = /^decimal\((\d+),\s*(\d+)\)$/.exec(type);
  if (decimal) return `decimal(${Number(decimal[1])},${Number(decimal[2])})`;
  throw invalidArgument('A supported, fully specified write type is required for ' + type);
}

export function deltaType(type: ParquetType): DeltaType {
  if (typeof type === 'string') {
    if (type === 'int') return 'integer';
    if (type === 'timestamp') return 'timestamp_ntz';
    if (type === 'timestamptz') return 'timestamp';
    return type;
  }
  if (type.type === 'struct') return {type: 'struct', fields: type.fields.map(f =>
    ({name: f.name, type: deltaType(f.type), nullable: !f.required, metadata: {}}))};
  if (type.type === 'list') return {type: 'array', elementType: deltaType(type.element), containsNull: !type.elementRequired};
  return {type: 'map', keyType: deltaType(type.key), valueType: deltaType(type.value), valueContainsNull: !type.valueRequired};
}

export function hudiType(type: ParquetType): HudiType {
  if (typeof type === 'string') {
    const decimal = /^decimal\((\d+),\s*(\d+)\)$/.exec(type);
    if (decimal) return {type: 'decimal', precision: Number(decimal[1]), scale: Number(decimal[2])};
    switch (type) {
      case 'timestamp': return 'timestamp_ntz';
      case 'timestamptz': return 'timestamp';
      case 'date': case 'string': case 'int': case 'long': case 'binary': case 'boolean': case 'float': case 'double': return type;
      default: throw invalidArgument('Unsupported Hudi type: ' + type);
    }
  }
  if (type.type === 'struct') return {type: 'struct', fields: type.fields.map(f =>
    ({name: f.name, type: hudiType(f.type), nullable: !f.required}))};
  if (type.type === 'list') return {type: 'array', element: hudiType(type.element), elementNullable: !type.elementRequired};
  if (type.key !== 'string') throw invalidArgument('Hudi maps require string keys');
  return {type: 'map', value: hudiType(type.value), valueNullable: !type.valueRequired};
}

export function nativeValue(value: SqlValue, parquet = false): unknown {
  if (value === null || typeof value !== 'object') return value;
  switch (value.kind) {
    case 'decimal': return formatDecimal(value);
    case 'date': return parquet ? value.day : formatDate(value);
    case 'timestamp':
      if (value.epochNanoseconds % 1000n) throw invalidArgument('Timestamp exceeds microsecond precision');
      return value.epochNanoseconds / 1000n;
    case 'binary': return new Uint8Array(value.bytes);
    case 'list': return value.elements.map(v => nativeValue(v, parquet));
    case 'struct': return Object.fromEntries(Object.entries(value.fields).map(([key, v]) => [key, nativeValue(v, parquet)]));
    case 'map': return new Map(value.entries.map(([k, v]) => [nativeValue(k, parquet), nativeValue(v, parquet)]));
    default: throw invalidArgument('Unsupported SQL write value: ' + value.kind);
  }
}
