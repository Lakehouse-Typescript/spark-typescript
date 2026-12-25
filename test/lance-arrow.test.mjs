import assert from 'node:assert/strict';
import test from 'node:test';
import { ChunkedVector, timestamp, vectorFromArray } from 'arrow-typescript';
import { arrowTimestampTicks } from '../dist/lance-arrow.js';

test('reads exact timestamp ticks from sliced and concatenated Arrow chunks', () => {
  const type = timestamp('ns');
  const chunks = new ChunkedVector(type, [
    vectorFromArray([1n, -123n, 1577836800123456789n], type).slice(1),
    vectorFromArray([987654321n, -1n], type),
  ]);
  assert.deepEqual([0, 1, 2, 3].map(row => arrowTimestampTicks(chunks, row)),
    [-123n, 1577836800123456789n, 987654321n, -1n]);
  assert.throws(() => arrowTimestampTicks(chunks, 4), /Missing Lance timestamp row/);
  assert.throws(() => arrowTimestampTicks(chunks, -1), /Invalid Lance timestamp row/);
  assert.throws(() => arrowTimestampTicks(vectorFromArray([1], 'float64'), 0), /Invalid Lance timestamp ticks/);
});
