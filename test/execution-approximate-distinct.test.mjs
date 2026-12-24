import assert from 'node:assert/strict';
import test from 'node:test';
import { approximateDistinctKernel } from '../dist/execution/index.js';

test('distinct sketches preserve SQL estimates across partition merges and duplicates', () => {
  const kernel = approximateDistinctKernel(value => 'n' + value);
  const parts = Array.from({ length: 7 }, kernel.create);
  const all = kernel.create();
  for (let i = 0; i < 10000; i++) {
    kernel.add(all, i);
    kernel.add(parts[i % 7], i);
    kernel.add(parts[(i + 1) % 7], i);
  }
  const merged = parts.reduce(kernel.merge, kernel.create());
  assert.deepEqual(merged, all);
  assert.equal(kernel.finish(merged), 10434n);
  const copy = kernel.merge(merged, kernel.create());
  copy.registers.fill(0);
  assert.equal(kernel.finish(merged), 10434n);
});

test('only the first non-null input reserves memory and known estimates bypass hashing', () => {
  const charges = [];
  const memory = { adjust: bytes => charges.push(bytes) };
  for (const estimate of [NaN, -1, Infinity, 4.6]) {
    const known = estimate === 4.6;
    const kernel = approximateDistinctKernel(known ? () => assert.fail() : String, estimate);
    const state = kernel.create();
    kernel.add(state, null, null, memory);
    assert.equal(kernel.finish(state), known ? 5n : 0n);
    assert.deepEqual(charges, []);
    kernel.add(state, 1, null, memory);
    kernel.add(state, 1, null, memory);
    assert.equal(kernel.finish(state), known ? 5n : 1n);
    assert.deepEqual(charges.splice(0), known ? [] : [1024]);
  }
});
