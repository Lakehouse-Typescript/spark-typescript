/** SQL-facing types shared by storage adapters. Nested field validation stays with the adapter. */
export type StorageColumnType =
  | 'boolean' | 'integer' | 'bigint' | 'double' | 'string'
  | 'date' | 'time' | 'binary' | 'variant' | 'file'
  | 'timestamp' | 'timestamptz' | 'decimal'
  | 'struct' | 'list' | 'map' | 'unknown';

export interface DecimalTypeMetadata {
  readonly precision: number;
  readonly scale: number;
}

/** Parse the decimal type spelling used by SQL and Iceberg schemas. */
export function decimalTypeMetadata(type: string | undefined): DecimalTypeMetadata | undefined {
  const match = /^decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)$/i.exec(type ?? '');
  if (!match) return;
  const precision = Number(match[1]);
  const scale = Number(match[2]);
  if (!Number.isSafeInteger(precision) || !Number.isSafeInteger(scale)) return;
  return { precision, scale };
}

export type StorageTimeUnit = 's' | 'ms' | 'us' | 'ns';

export const storageTimeUnitNanoseconds: Readonly<Record<StorageTimeUnit, bigint>> =
  Object.freeze({ s: 1_000_000_000n, ms: 1_000_000n, us: 1_000n, ns: 1n });

/** Iceberg timestamps retain their physical precision through schema conversion. */
export function icebergTimestampUnit(type: string): 'us' | 'ns' | undefined {
  if (type === 'timestamp' || type === 'timestamptz') return 'us';
  if (type === 'timestamp_ns' || type === 'timestamptz_ns') return 'ns';
  return undefined;
}

/** Resolve compatible historical partition types using Iceberg promotions. */
export function widenIcebergPartitionType(
  previous: string | undefined, next: string | undefined,
): string | undefined {
  if (next === undefined || next === 'unknown') return previous;
  if (previous === undefined || previous === 'unknown' || previous === next) return next;
  if ((previous === 'int' && next === 'long') ||
      (previous === 'long' && next === 'int')) return 'long';
  if ((previous === 'float' && next === 'double') ||
      (previous === 'double' && next === 'float')) return 'double';
  const left = decimalTypeMetadata(previous);
  const right = decimalTypeMetadata(next);
  if (left && right && left.scale === right.scale) {
    return `decimal(${Math.max(left.precision, right.precision)},${left.scale})`;
  }
  return previous;
}

const icebergTypes: Readonly<Record<string, StorageColumnType>> = Object.freeze({
  int: 'integer',
  long: 'bigint',
  float: 'double',
  double: 'double',
  uuid: 'string',
  string: 'string',
  boolean: 'boolean',
  date: 'date',
  time: 'time',
  binary: 'binary',
  variant: 'variant',
  file: 'file',
  timestamp: 'timestamp',
  timestamp_ns: 'timestamp',
  timestamptz: 'timestamptz',
  timestamptz_ns: 'timestamptz',
  struct: 'struct',
  list: 'list',
  map: 'map',
  unknown: 'unknown',
});

/** Resolve an Iceberg type name without imposing a frontend's spatial policy. */
export function icebergStorageColumnType(type: string): StorageColumnType | undefined {
  if (type.startsWith('decimal(') && decimalTypeMetadata(type)) return 'decimal';
  if (/^fixed\[\s*[1-9]\d*\s*\]$/.test(type)) return 'binary';
  return Object.hasOwn(icebergTypes, type) ? icebergTypes[type] : undefined;
}
