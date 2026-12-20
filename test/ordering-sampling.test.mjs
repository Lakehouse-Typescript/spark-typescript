import assert from 'node:assert/strict';
import test from 'node:test';

import { compareValues, sortValues } from '../dist/ordering.js';
import { poissonSample, randomBelow, randomIndex, seededRandom, validateSampleFraction } from '../dist/sampling.js';

test('ordering handles numeric, date, mixed and unprintable values', () => {
  for (const [left, right] of [
    [null, undefined], [undefined, 0], [-0, 0], [1, 2], [Infinity, NaN],
    [2n, 3n], ['a', 'b'], [new Date(0), new Date(1)], [new Date(0), new Date(NaN)],
    [false, 1], [1, 1n], [1n, 'a'], ['a', new Date(0)], [new Date(0), Symbol()],
    [Symbol(), {}], [{}, () => {}],
  ]) {
    assert(compareValues(left, right) < 0);
    assert(compareValues(right, left) > 0);
  }
  assert.equal(compareValues(NaN, NaN), 0);
  assert.equal(compareValues(new Date(NaN), new Date(NaN)), 0);
  assert.equal(compareValues(new Date(1), new Date(1)), 0);
  assert.equal(compareValues(Object.create(null), {}), 0);
  assert.deepEqual(sortValues([2, undefined, 1], compareValues), [undefined, 1, 2]);
  assert.deepEqual(sortValues([2, 1], compareValues), [1, 2]);
});

test('sampling handles rejection, wide ranges and large means', () => {
  const draws = [0.9999999999, 0];
  assert.equal(randomBelow(() => draws.shift(), 3n), 0n);
  assert.equal(randomBelow(() => 0, 1n << 40n), 0n);
  assert.equal(randomIndex(() => 0, 1), 0);
  assert.equal(seededRandom(2, 1)(), seededRandom(2, 1)());
  assert.equal(poissonSample(0, () => 0.5), 0);
  assert(poissonSample(31, () => 0.5) > 0);
  assert.throws(() => validateSampleFraction(false, 2), { code: 'INVALID_ARGUMENT' });
  assert.throws(() => validateSampleFraction(true, Number.MAX_SAFE_INTEGER + 1),
    { code: 'INVALID_ARGUMENT' });
});
