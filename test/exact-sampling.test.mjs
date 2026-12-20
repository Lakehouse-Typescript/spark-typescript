import assert from 'node:assert/strict';
import test from 'node:test';

import { SparkKeyMap } from '../dist/key-map.js';
import { createExactSampleSelections, exactSampleCount } from '../dist/pair-rdd.js';

test('exact sample counts retain precision beyond safe integer row counts', () => {
  const total = 1n << 53n;
  assert.equal(exactSampleCount(10n, 0.25), 3);
  assert.equal(exactSampleCount(total, 0.5), 2 ** 52);
  assert.equal(exactSampleCount(total, 2 ** -53), 1);
  assert.equal(exactSampleCount(total, Number.MIN_VALUE), 1);
  assert.equal(exactSampleCount(total, 0), 0);
  assert.throws(() => exactSampleCount(total, 2 ** 52), /safe integer range/);
});

test('exact selections validate counts and distribute draws across partitions', () => {
  const rates = new SparkKeyMap().set('a', 1).set('b', 0);
  const counts = [[['a', 2n]], [['a', 1n], ['b', 1n]]];
  const selected = createExactSampleSelections(counts, rates, false, 4, 2);
  assert.deepEqual(selected.map((entries) => entries.length), [2, 1]);
  assert.deepEqual(selected[0].map((entry) => entry[2]).sort(), [0n, 1n]);
  assert.deepEqual(selected[1].map((entry) => entry[2]), [0n]);
  const repeated = createExactSampleSelections(counts, rates, true, 4, 2);
  assert.equal(repeated.flat().length, 3);
  const large = createExactSampleSelections([[[ 'a', 1n << 53n ]]],
    new SparkKeyMap().set('a', 2 ** -53), true, 4, 1);
  assert.equal(large[0].length, 1);
  assert(large[0][0][2] < (1n << 53n));
  assert.throws(() => createExactSampleSelections(counts, rates, false, 4, 1), /partition counts/);
  assert.throws(() => createExactSampleSelections([[['a', 0n]]], rates, false, 4, 1), /partition counts/);
  assert.throws(() => createExactSampleSelections([[['a', 1n], ['a', 1n]]], rates, false, 4, 1),
    /duplicate partition counts/);
  assert.throws(() => createExactSampleSelections([[[ 'a', 2n ]]],
    new SparkKeyMap().set('a', Number.MAX_SAFE_INTEGER), true, 4, 1), /safe integer range/);
});
