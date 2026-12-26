import assert from 'node:assert/strict';
import test from 'node:test';

import {
  createParallelizedPlan, createRemoteFunction, defineRemoteTask, executeRemotePlan,
  extendRemotePlan, getRemoteBroadcastCaptures, getRemoteTaskDescriptor,
  remoteFunctionCapture, selectRemotePartition,
} from '../dist/remote.js';
import { executeTaskWithRetries } from '../dist/execution.js';

const signal = new AbortController().signal;
const plan = (rows, ...operations) => ({
  ...createParallelizedPlan([rows]), operations,
});
const run = async (value, resolveBroadcast, resolveShuffle) =>
  Array.fromAsync(await executeRemotePlan(value, 0, 0, signal, resolveBroadcast, resolveShuffle));

test('remote plans validate selected partitions and compose registered tasks', async () => {
  const source = createParallelizedPlan([[1], [2]]);
  assert.deepEqual(selectRemotePartition(source, 1).source, {
    kind: 'parallelized', partitions: [[2]], selectedPartitionId: 1,
  });
  assert.throws(() => selectRemotePartition(source, 2), /outside/);
  const selected = selectRemotePartition(source, 1);
  assert.throws(() => selectRemotePartition(selected, 0), /different partition/);
  for (const kind of [
    'shuffle', 'cogroup', 'cartesian', 'union', 'coalesce', 'zip', 'zipPartitions',
    'intersection', 'subtractByKey',
  ]) {
    const item = { source: { kind, reducePartitionId: 1, outputPartitionId: 1 }, operations: [] };
    assert.equal(selectRemotePartition(item, 1), item);
    assert.throws(() => selectRemotePartition(item, 0), /different partition/);
  }
  const task = defineRemoteTask((value) => value + 1);
  assert.equal(extendRemotePlan(undefined, 'map', task), undefined);
  assert.equal(extendRemotePlan(source, 'map', () => 1), undefined);
  assert.equal(extendRemotePlan(source, 'map'), undefined);
  assert.deepEqual(await run(extendRemotePlan(plan([1, 2]), 'map', task)), [2, 3]);
  assert.equal(extendRemotePlan(source, 'glom').operations[0].kind, 'glom');
  assert.equal(typeof getRemoteTaskDescriptor(task).source, 'string');
});

test('remote plan execution reports invalid input and unavailable shuffles', async () => {
  await assert.rejects(run({ source: { kind: 'parallelized', partitions: [] }, operations: [] }), /outside/);
  const shuffle = { kind: 'shuffle' };
  await assert.rejects(run({ source: shuffle, operations: [] }), /shuffle source is unavailable/);
  const cogroup = { source: { kind: 'cogroup', left: {}, right: {} }, operations: [] };
  await assert.rejects(run(cogroup), /cogroup shuffle is unavailable/);
  await assert.rejects(run(cogroup, undefined, async () => [42]), /key-value pairs/);
  const subtract = { source: { kind: 'subtractByKey', left: plan([42]), right: plan([]),
    leftPartitionId: 0, rightPartitionId: 0, outputPartitionId: 0 }, operations: [] };
  await assert.rejects(run(subtract), /key-value pairs/);
  const left = { side: 'left' };
  const right = { side: 'right' };
  const groups = { source: { kind: 'cogroup', left, right }, operations: [] };
  await assert.rejects(run(groups, undefined, async (side) => side === left ? [['a', 1]] : [42]),
    /key-value pairs/);
  assert.deepEqual(await run(groups, undefined, async (side) => side === left
    ? [['a', 1], ['a', 2]] : [['a', 3], ['b', 4]]),
  [['a', [[1, 2], [3]]], ['b', [[], [4]]]]);
  for (const kind of ['sampleByKey', 'sampleByKeyExactCounts', 'sampleByKeyExact', 'filterByKey', 'combineByKey']) {
    const operation = { kind, withReplacement: false, seed: 1, fractions: [], selections: [],
      key: 'a', combineByKey: { mergeCombiners: { source: '(a, b) => a + b', captures: {} } } };
    await assert.rejects(run(plan([42], operation)), /key-value pairs/);
  }
  await assert.rejects(run(plan([1], { kind: 'combineByKey' })), /merge callback/);
  for (const kind of ['sortByKey', 'takeOrdered']) {
    const operation = { kind, limit: 2, ascending: true,
      fn: { source: '() => "invalid"', captures: {} } };
    await assert.rejects(run(plan(kind === 'sortByKey' ? [['a', 1], ['b', 2]] : [2, 1], operation)),
      /comparator must return a number/);
  }
});

test('remote exact samples preserve draw order and repeated selections', async () => {
  const rows = [['a', 1], ['a', 2], ['b', 3], ['a', 4]];
  assert.deepEqual(await run(plan(rows, { kind: 'sampleByKeyExactCounts' })),
    [[['a', 3n], ['b', 1n]]]);
  assert.deepEqual(await run(plan(rows, {
    kind: 'sampleByKeyExact', selections: [['a', 0, 0n, 1], ['a', 0, 0n, 0], ['a', 0, 2n, 2]],
  })), [['a', 1], ['a', 1], ['a', 4]]);
  assert.deepEqual(await run(plan([9, 1, 8, 2, 7, 3, 6, 4, 5], {
    kind: 'takeOrdered', ascending: true, limit: 4,
  })), [1, 2, 3, 4]);
});

test('remote captures resolve nested functions and report unavailable values', async () => {
  const broadcast = { __sparkBroadcast: true, contextId: 'context', id: 2 };
  const inner = { source: '() => value.value', captures: { value: broadcast } };
  const outer = { source: '() => nested()', captures: { nested: remoteFunctionCapture(inner) } };
  const shared = plan([1], { kind: 'map', fn: outer });
  const tree = { source: { kind: 'zip', left: shared, right: shared }, operations: [] };
  assert.deepEqual(getRemoteBroadcastCaptures(tree), [broadcast]);
  assert.equal(createRemoteFunction(outer, (context, id) => `${context}:${id}`)(), 'context:2');
  assert.throws(() => createRemoteFunction(outer)(), /available on workers/);
  assert.throws(() => createRemoteFunction({ source: '42', captures: {} }), /not a function/);
  assert.throws(() => createRemoteFunction({ source: '(', captures: {} }), /could not be compiled/);
  assert.throws(() => createRemoteFunction({ source: '() => 1', captures: { TaskContext: 1 } }),
    /non-reserved/);

  for (const kind of ['long', 'double']) {
    const capture = { __sparkAccumulator: kind, id: 0 };
    for (const method of ['value', 'sum', 'count', 'avg', 'isZero']) {
      const read = createRemoteFunction({ source: `() => accumulator.${method}()`,
        captures: { accumulator: capture } });
      assert.throws(read, /read on the driver/);
    }
    const add = createRemoteFunction({ source: '(value) => accumulator.add(value)',
      captures: { accumulator: capture } });
    assert.throws(() => add('invalid'), /values must be/);
    await executeTaskWithRetries({ jobId: 0, stageId: 0, partitionId: 0, maxFailures: 1, signal,
      run(task) {
        add(kind === 'long' ? 2n : 2);
        assert.deepEqual(task._getRemoteAccumulatorUpdates(), [{ id: 0, kind, value: kind === 'long' ? 2n : 2 }]);
      },
    });
  }
});
