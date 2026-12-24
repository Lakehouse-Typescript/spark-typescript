import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { SparkConf, SparkContext, TaskContext } from '../dist/index.js';

test('bucketed reducers bound distinct keys per merge and account for spill traffic', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-buckets-'));
  const context = new SparkContext(new SparkConf({ master: 'local[2]' })
    .set('spark.local.dir', directory).set('spark.memory.limit', '64k')
    .set('spark.shuffle.reduceBuckets', '8'));
  t.after(async () => {
    await context.stop();
    await rm(directory, { recursive: true, force: true });
  });
  const pairs = context.parallelize(Array.from({ length: 8192 }, (_, i) => i), 4)
    .mapToPair(i => [i % 4096, i]);
  const result = await context.withJobMetrics(() => pairs.reduceByKey((a, b) => a + b, 2).collect());
  assert.deepEqual(result.value.sort((a, b) => a[0] - b[0]),
    Array.from({ length: 4096 }, (_, i) => [i, 4096 + 2 * i]));
  const attempts = result.metrics[0].recentTaskAttempts;
  const total = key => attempts.reduce((sum, attempt) => sum + attempt[key], 0);
  assert.equal(total('combineInputRecords'), 8192);
  assert.equal(total('combineOutputRecords'), 4096);
  assert.ok(total('spillRuns') > 4);
  assert.ok(total('spillBytesRead') > 0);
  assert.equal(total('spillBytesRead'), total('spillBytesWritten'));
  assert.ok(Math.max(...attempts.map(task => task.peakReduceKeys)) < 400);
  assert.ok(Object.isFrozen(attempts) && attempts.every(Object.isFrozen));
  assert.deepEqual(await readdir(directory), []);
});

test('retries preserve structural keys and per-key order across buckets', async (t) => {
  const context = new SparkContext(new SparkConf({ master: 'local[1]' })
    .set('spark.memory.limit', '128b').set('spark.shuffle.reduceBuckets', '4')
    .set('spark.task.maxFailures', '2'));
  t.after(() => context.stop());
  const pairs = context.parallelize(Array.from({ length: 120 }, (_, i) => i), 2)
    .mapToPair(i => {
      if (i === 50 && TaskContext.get().attemptNumber === 0) throw new Error('retry');
      return [{ id: i % 3 }, [i]];
    });
  const result = await context.withJobMetrics(() => pairs.reduceByKey(async (a, b) => a.concat(b), 1).collect());
  assert.equal(result.value.length, 3);
  for (const [{ id }, values] of result.value) {
    assert.deepEqual(values, Array.from({ length: 40 }, (_, i) => i * 3 + id));
  }
  const failed = result.metrics[0].recentTaskAttempts.filter(a => a.status === 'failed');
  assert.equal(failed.length, 1);
  assert.equal(failed[0].combineInputRecords, 50);
  assert.ok(failed[0].spillRuns > 0);
});
