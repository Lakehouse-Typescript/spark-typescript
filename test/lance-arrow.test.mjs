import assert from 'node:assert/strict';
import test from 'node:test';
import { makeData, makeVector, TimestampNanosecond } from 'apache-arrow';
import { arrowTimestampTicks } from '../dist/lance-arrow.js';

test('reads exact timestamp ticks from sliced and concatenated Arrow chunks', () => {
  const vector = values => makeVector(makeData({
    type: new TimestampNanosecond(), data: BigInt64Array.from(values), length: values.length,
  }));
  const chunks = vector([1n, -123n, 1577836800123456789n]).slice(1)
    .concat(vector([987654321n, -1n])).data;
  assert.equal(chunks.length, 2);
  assert.deepEqual([0, 1, 2, 3].map(row => arrowTimestampTicks(chunks, row)),
    [-123n, 1577836800123456789n, 987654321n, -1n]);
  assert.throws(() => arrowTimestampTicks(chunks, 4), /Missing Lance timestamp row/);
  assert.throws(() => arrowTimestampTicks(chunks, -1), /Invalid Lance timestamp row/);
  assert.throws(() => arrowTimestampTicks([{ length: 1, values: [1] }], 0), /Invalid Lance timestamp ticks/);
});
