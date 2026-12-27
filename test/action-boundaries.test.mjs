import assert from 'node:assert/strict';
import test from 'node:test';
import { serialize } from 'node:v8';

import { SparkConf, SparkContext } from '../dist/index.js';
import { INTERNAL_FACTORY_TOKEN } from '../dist/internal.js';
import { defaultPartition } from '../dist/pair-rdd.js';

test('empty actions and partition limits are validated', async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[2]'));
  t.after(() => context.stop());
  const source = context.parallelize([3, 1, 2], 2);
  assert.deepEqual(await source.take(0), []);
  assert.deepEqual(await source.takeSample(false, 0, 1), []);
  assert.deepEqual(await source.sortBy((value) => value, true, 2, (a, b) => a - b).collect(), [1, 2, 3]);
  assert.throws(() => source.subtract(source, 0), /Partition count/);
  assert.throws(() => source.intersection(source, 0), /Partition count/);
  const partitions = source.numPartitions;
  try {
    source.numPartitions = Number.MAX_SAFE_INTEGER;
    assert.throws(() => context.union([source, source]), /too many partitions/);
    assert.throws(() => source.cartesian(source), /too many partitions/);
  } finally {
    source.numPartitions = partitions;
  }
});

test('remote index and union report malformed executor results', async (t) => {
  t.mock.method(globalThis, 'fetch', async (_url, options) => options.method === 'DELETE'
    ? new Response(null, { status: 204 })
    : new Response(serialize({ ok: true, result: [-1n] }), {
      headers: { 'content-type': 'application/vnd.spark-typescript.task' },
    }));
  const context = new SparkContext(new SparkConf().setMaster('remote')
    .setExecutors(['http://127.0.0.1:12345'], 'local-boundary-test-token')
    .set('spark.task.maxFailures', '1'));
  t.after(() => context.stop());
  const source = context.parallelize([1, 2], 2);
  const filtered = source.filter(context.task(() => true));
  await assert.rejects(filtered.zipWithIndex().collect(), /invalid partition row count/);
  await assert.rejects(filtered.count(), /invalid partition row count/);
  await assert.rejects(filtered.countApprox(5000), /invalid partition row count/);
  await assert.rejects(filtered.takeSample(false, 1), /invalid partition row count/);
  const missing = context.parallelize([1], 1);
  missing._remotePlanFor = async () => undefined;
  await assert.rejects(context.union([missing]).collect(), /Remote union input has no worker plan/);
  const pairs = context.parallelizePairs([['a', 1]], 1);
  assert.throws(() => pairs.repartitionAndSortWithinPartitions(1, defaultPartition, true, () => 0),
    /Wrap custom remote comparators/);
  assert.throws(() => context._mapToPair(INTERNAL_FACTORY_TOKEN, source, (value) => [value, value]),
    /Wrap remote task callbacks/);
  await assert.rejects(context.union([source])._remotePlanFor(-1, {}), /Union partition -1 is invalid/);
});

test('remote shuffle rejects invalid round-robin row counts', async (t) => {
  t.mock.method(globalThis, 'fetch', async (_url, options) => options.method === 'DELETE'
    ? new Response(null, { status: 204 })
    : new Response(serialize({ ok: true, result: [] }), {
      headers: { 'content-type': 'application/vnd.spark-typescript.task' },
    }));
  const context = new SparkContext(new SparkConf().setMaster('remote')
    .setExecutors(['http://127.0.0.1:12345'], 'local-boundary-test-token')
    .set('spark.task.maxFailures', '1'));
  t.after(() => context.stop());
  await assert.rejects(context.parallelize([1], 1).repartition(2).collect(), /invalid shuffle row count/);
});

test('summary actions require one valid result from each partition', async (t) => {
  let result;
  t.mock.method(globalThis, 'fetch', async (_url, options) => options.method === 'DELETE'
    ? new Response(null, { status: 204 })
    : new Response(serialize({ ok: true, result }), {
      headers: { 'content-type': 'application/vnd.spark-typescript.task' },
    }));
  const context = new SparkContext(new SparkConf().setMaster('remote')
    .setExecutors(['http://127.0.0.1:12345'], 'local-summary-test-token')
    .set('spark.task.maxFailures', '1'));
  t.after(() => context.stop());
  const values = context.parallelize([1], 1);
  const range = context.range(0, 3, 1, 1);
  result = [2n];
  await assert.rejects(range.stats(), { code: 'TASK_FAILED' });
  await assert.rejects(range.sum(), { code: 'TASK_FAILED' });
  for (result of [[], [1n, 2n], ['1'], [-1n]]) {
    await assert.rejects(values.count(), { code: 'TASK_FAILED' });
    await assert.rejects(values.stats(), { code: 'TASK_FAILED' });
    await assert.rejects(values.sum(), { code: 'TASK_FAILED' });
    await assert.rejects(values.histogram(2), { code: 'TASK_FAILED' });
  }
  for (result of [[], [[1n, 2n]], [[-1n]], [[1]]]) {
    await assert.rejects(values.histogram([0, 10]), { code: 'TASK_FAILED' });
  }
  for (result of [[1n], [[[1, 0n]]], [[[1, 2]]]]) {
    await assert.rejects(values.countByValueApprox(5000), { code: 'TASK_FAILED' });
  }
});
