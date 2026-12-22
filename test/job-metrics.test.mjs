import assert from 'node:assert/strict';
import test from 'node:test';

import { SparkConf, SparkContext, TaskContext } from '../dist/index.js';

function localContext(t, maxFailures = 4) {
  const context = new SparkContext(new SparkConf()
    .setMaster('local[2]')
    .set('spark.task.maxFailures', String(maxFailures)));
  t.after(() => context.stop());
  return context;
}

test('job metrics capture RDD actions without changing their result values', async (t) => {
  const context = localContext(t);
  const rdd = context.parallelize([1, 2, 3, 4], 2);
  const captured = await context.withJobMetrics(() =>
    rdd.map((value) => value * 2).collect());

  assert.deepEqual(captured.value, [2, 4, 6, 8]);
  assert.equal(captured.jobIds.length, 1);
  assert.equal(captured.metrics.length, 1);
  const metrics = captured.metrics[0];
  assert.equal(metrics.jobId, captured.jobIds[0]);
  assert.equal(metrics.status, 'succeeded');
  assert.equal(metrics.stageCount, 1);
  assert.equal(metrics.taskCount, 2);
  assert.equal(metrics.taskAttempts, 2);
  assert.equal(metrics.completedTasks, 2);
  assert.equal(metrics.failedTasks, 0);
  assert.equal(metrics.failedTaskAttempts, 0);
  assert.equal(metrics.retriedTasks, 0);
  assert(metrics.durationMs >= 0);
  assert(Object.isFrozen(metrics));
  assert.deepEqual(context.metrics(metrics.jobId), metrics);
});

test('job metrics count retries and failed attempts', async (t) => {
  const context = localContext(t, 2);
  const rdd = context.parallelize([7], 1).map((value) => {
    if (TaskContext.get().attemptNumber === 0) throw new Error('retry once');
    return value * 2;
  });
  const captured = await context.withJobMetrics(() => rdd.collect());
  const [metrics] = captured.metrics;

  assert.deepEqual(captured.value, [14]);
  assert.equal(metrics.status, 'succeeded');
  assert.equal(metrics.taskCount, 1);
  assert.equal(metrics.taskAttempts, 2);
  assert.equal(metrics.completedTasks, 1);
  assert.equal(metrics.failedTasks, 0);
  assert.equal(metrics.failedTaskAttempts, 1);
  assert.equal(metrics.retriedTasks, 1);
});

test('job metrics retain failed task details when callers handle action errors', async (t) => {
  const context = localContext(t, 2);
  const rdd = context.parallelize([7], 1).map(() => {
    throw new Error('task failed');
  });
  const captured = await context.withJobMetrics(async () => {
    await assert.rejects(rdd.collect(), /task failed/);
    return 'handled';
  });
  const [metrics] = captured.metrics;

  assert.equal(captured.value, 'handled');
  assert.equal(metrics.status, 'failed');
  assert.equal(metrics.taskCount, 1);
  assert.equal(metrics.taskAttempts, 2);
  assert.equal(metrics.completedTasks, 0);
  assert.equal(metrics.failedTasks, 1);
  assert.equal(metrics.failedTaskAttempts, 2);
  assert.equal(metrics.retriedTasks, 1);
  assert.equal(metrics.errorMessage, 'task failed');
});

test('job metrics include partitions consumed through a local iterator', async (t) => {
  const context = localContext(t);
  const rdd = context.parallelize([1, 2, 3], 2);
  const captured = await context.withJobMetrics(async () => {
    const values = [];
    for await (const value of rdd.toLocalIterator()) values.push(value);
    return values;
  });

  assert.deepEqual(captured.value, [1, 2, 3]);
  assert.equal(captured.metrics.length, 1);
  assert.equal(captured.metrics[0].status, 'succeeded');
  assert.equal(captured.metrics[0].taskCount, 2);
  assert.equal(captured.metrics[0].completedTasks, 2);
});

test('job metrics include shuffle stages and their task attempts', async (t) => {
  const context = localContext(t);
  const rdd = context.parallelizePairs([
    ['a', 1], ['b', 2], ['a', 3], ['b', 4],
  ], 2).reduceByKey((left, right) => left + right, 2);
  const captured = await context.withJobMetrics(() => rdd.collect());
  const [metrics] = captured.metrics;

  assert.deepEqual(new Map(captured.value), new Map([['a', 4], ['b', 6]]));
  assert.equal(metrics.status, 'succeeded');
  assert.equal(metrics.stageCount, 2);
  assert(metrics.taskCount >= 4);
  assert.equal(metrics.taskAttempts, metrics.taskCount);
  assert.equal(metrics.completedTasks, metrics.taskCount);
});

test('job metrics retain a bounded set of recent snapshots', async (t) => {
  const context = localContext(t);
  const rdd = context.parallelize([1], 1);
  const first = await context.withJobMetrics(() => context.runJob(rdd, () => undefined, []));
  for (let index = 0; index < 100; index += 1) {
    await context.runJob(rdd, () => undefined, []);
  }

  const captured = await context.withJobMetrics(() => context.runJob(rdd, () => undefined, []));
  const latestJobId = captured.jobIds[0];
  assert.equal(context.metrics(latestJobId)?.status, 'succeeded');
  assert.equal(context.metrics(-1), undefined);
  assert.equal(context.metrics(first.jobIds[0]), undefined);
});
