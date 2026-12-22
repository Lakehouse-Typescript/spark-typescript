import assert from 'node:assert/strict';
import test from 'node:test';

import { createRemoteFunction, executeRemotePlan } from '../dist/remote.js';

const signal = new AbortController().signal;
const range = { source: { kind: 'range', start: 0n, step: 1n, baseSize: 1n,
  extraItems: 0n, outputBigInt: false, numPartitions: 2 }, operations: [] };
const selected = { source: { kind: 'parallelized', partitions: [[5]], selectedPartitionId: 1 }, operations: [] };

test('nested remote plans select range and materialized partitions', async () => {
  const plan = (kind, left, right, extra = {}) => ({ source: {
    kind, left, right, leftPartitionId: 1, rightPartitionId: 1, outputPartitionId: 0, ...extra,
  }, operations: [] });
  const run = async (source) => Array.fromAsync(await executeRemotePlan(source, 0, 0, signal));
  assert.deepEqual(await run(plan('cartesian', range, selected)), [[1, 5]]);
  assert.deepEqual(await run(plan('cartesian', selected, range)), [[5, 1]]);
  assert.deepEqual(await run(plan('zip', range, selected)), [[1, 5]]);
  assert.deepEqual(await run(plan('zip', selected, range)), [[5, 1]]);
  const mapper = { source: 'async function* (left, right) { yield [(await left.next()).value, (await right.next()).value]; }', captures: {} };
  assert.deepEqual(await run(plan('zipPartitions', range, selected, { mapper })), [[1, 5]]);
  assert.deepEqual(await run(plan('zipPartitions', selected, range, { mapper })), [[5, 1]]);
});

test('remote tasks validate capture objects and preserve thrown values', () => {
  assert.throws(() => createRemoteFunction({ source: '() => 1', captures: {
    get value() { throw 'capture failed'; },
  } }), /capture failed/);
});
