import { invalidArgument } from './errors.js';
import type { SparkKeyEntry } from './key-map.js';
import { hashStructuralKey, structuralKey } from './structural-key.js';

/** Assigns a key to a partition by its hash. Equal keys share a partition. */
export function defaultPartition(key: unknown, numPartitions: number): number {
  validatePartitionCount(numPartitions);
  return partitionForHash(hashKey(key), numPartitions);
}

/** Assigns a grouped key like {@link defaultPartition}, without encoding it again. */
export function defaultEntryPartition(
  entry: SparkKeyEntry<unknown, unknown>,
  numPartitions: number,
): number {
  return partitionForHash(entry.structure === undefined
    ? hashKey(entry.key)
    : hashStructuralKey(entry.structure), numPartitions);
}

function partitionForHash(hash: number, numPartitions: number): number {
  return ((hash % numPartitions) + numPartitions) % numPartitions;
}

function hashKey(value: unknown): number {
  if (value === null) return 0;
  switch (typeof value) {
    case 'undefined': return 0;
    case 'boolean': return value ? 1231 : 1237;
    case 'number': return hashNumber(value);
    case 'bigint':
      // Only the low 64 bits participate, even for wider or negative keys.
      numericBits.setBigInt64(0, value);
      return numericBits.getInt32(0) ^ numericBits.getInt32(4);
    case 'string': return hashString(value);
    case 'symbol': return symbolHash(value);
    case 'function': return objectHash(value);
    case 'object': return objectHash(value);
  }
  return 0;
}

function hashString(value: string): number {
  let hash = 0;
  for (let index = 0; index < value.length; index += 1) {
    hash = Math.imul(hash, 31) + value.charCodeAt(index) | 0;
  }
  return hash;
}

// Each worker can reuse one view since no callback runs between the write and reads.
const numericBits = new DataView(new ArrayBuffer(8));

function hashNumber(value: number): number {
  if ((value | 0) === value) return value;
  if (Number.isNaN(value)) return 0x7ff80000;
  numericBits.setFloat64(0, value);
  return numericBits.getInt32(0) ^ numericBits.getInt32(4);
}

const objectHashes = new WeakMap<object, number>();
let nextObjectHash = 1;

function objectHash(value: object): number {
  const key = structuralKey(value);
  return key === undefined ? identityHash(value) : hashStructuralKey(key);
}

function identityHash(value: object): number {
  const existing = objectHashes.get(value);
  if (existing !== undefined) return existing;
  const hash = nextObjectHash;
  nextObjectHash += 1;
  objectHashes.set(value, hash);
  return hash;
}

function symbolHash(value: symbol): number {
  return hashString(value.description ?? '');
}

function validatePartitionCount(count: number): void {
  if (!Number.isSafeInteger(count) || count < 1) {
    throw invalidArgument('Partition count must be a positive safe integer');
  }
}
