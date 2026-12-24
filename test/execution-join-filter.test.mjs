import assert from 'node:assert/strict';
import test from 'node:test';
import {
  integerJoinFilter, runtimeFilterKeyLimit, propagateJoinFilters,
} from '../dist/execution/index.js';

test('integer pushdown validates the entire set before exposing a filter', () => {
  const valid = [-2147483648, 2147483647];
  assert.deepEqual(integerJoinFilter(2, 'integer', new Set(valid), 2),
    { column: 2, values: valid });
  const wide = [-(1n << 63n), 1, (1n << 63n) - 1n];
  assert.deepEqual(integerJoinFilter(0, 'bigint', new Set(wide), 3),
    { column: 0, values: wide });
  for (const type of ['integer', 'bigint']) {
    for (const key of [NaN, Infinity, 0.5, 2 ** 53, '1', -(1n << 63n) - 1n, 1n << 63n]) {
      assert.equal(integerJoinFilter(0, type, new Set([1, key]), 2), undefined);
    }
    assert.equal(integerJoinFilter(0, type, new Set(valid), 1.9), undefined);
    assert.equal(integerJoinFilter(0, type, new Set(), 2), undefined);
  }
  for (const key of [-2147483649, 2147483648, 1n]) {
    assert.equal(integerJoinFilter(0, 'integer', new Set([key]), 1), undefined);
  }
});

test('filter caps scale with cardinality and scan width', () => {
  assert.equal(runtimeFilterKeyLimit(9, false), 3);
  assert.equal(runtimeFilterKeyLimit(120000, false), 32768);
  assert.equal(runtimeFilterKeyLimit(600000, false), 100000);
  assert.equal(runtimeFilterKeyLimit(3000000, false), 262144);
  assert.equal(runtimeFilterKeyLimit(3000000, true), 400000);
});

test('duplicate equalities retain the smallest filter without copying values', () => {
  const values = [9];
  const { leftFilters, rightFilters } = propagateJoinFilters(
    1, [[0, 0], [0, 0], [0, 1]], undefined,
    [{ column: 0, values: [8, 9] }, { column: 0, values }], () => true,
  );
  assert.equal(leftFilters.length, 1);
  assert.equal(rightFilters.length, 2);
  for (const filter of [...leftFilters, ...rightFilters]) assert.equal(filter.values, values);
});
