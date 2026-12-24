import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decimalTypeMetadata, icebergStorageColumnType, icebergTimestampUnit,
  storageTimeUnitNanoseconds, widenIcebergPartitionType,
} from '../dist/execution/index.js';

test('resolves decimal metadata and compatible historical types', () => {
  assert.deepEqual(decimalTypeMetadata('DECIMAL( 24,  2 )'), { precision: 24, scale: 2 });
  assert.equal(decimalTypeMetadata('decimal(12,no)'), undefined);
  assert.equal(icebergStorageColumnType('decimal(no)'), undefined);
  assert.equal(widenIcebergPartitionType('decimal(9, 2)', 'decimal(24,2)'), 'decimal(24,2)');
  assert.equal(widenIcebergPartitionType('decimal(9,2)', 'decimal(24,3)'), 'decimal(9,2)');
  assert.equal(widenIcebergPartitionType('int', 'long'), 'long');
  assert.equal(widenIcebergPartitionType('double', 'float'), 'double');
  assert.equal(widenIcebergPartitionType('unknown', 'string'), 'string');
});

test('preserves physical timestamp precision', () => {
  assert.equal(icebergTimestampUnit('timestamp'), 'us');
  assert.equal(icebergTimestampUnit('timestamptz_ns'), 'ns');
  assert.equal(icebergTimestampUnit('time'), undefined);
  assert.equal(storageTimeUnitNanoseconds.ms, 1_000_000n);
  assert.equal(storageTimeUnitNanoseconds.us, 1_000n);
  assert.equal(storageTimeUnitNanoseconds.ns, 1n);
});
