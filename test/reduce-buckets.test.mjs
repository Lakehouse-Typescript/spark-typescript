import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setImmediate as nextTurn } from 'node:timers/promises';
import { SparkConf, SparkContext, TaskContext } from '../dist/index.js';

for (const spill of [false, true]) {
  test(`sparse shuffles keep map order and empty reducers ${spill ? 'on disk' : 'in memory'}`, async t => {
    const conf = new SparkConf().setMaster('local[4]');
    if (spill) {
      conf.set('spark.memory.limit', '1k').set('spark.shuffle.reduceBuckets', '16');
    }
    const sc = new SparkContext(conf);
    t.after(() => sc.stop());
    const pairs = sc.range(0, 24, 1, 24).filter(i => i % 4 !== 1).mapToPair(async i => {
      if (i === 0) { await nextTurn(); }
      return [i % 3, i];
    });
    const target = key => key === 1 ? 0 : 63;
    const result = await pairs.combineByKey(
      value => [value],
      (values, value) => values.concat(value),
      async (left, right) => { left.push(...right); return left; },
      64, target,
    ).collectPartitions();
    assert.equal(result.length, 64);
    assert.deepEqual(result[0], [[1, [4, 7, 10, 16, 19, 22]]]);
    assert.deepEqual(result.slice(1, 63), Array.from({ length: 62 }, () => []));
    assert.deepEqual(result[63].sort(([a], [b]) => a - b), [
      [0, [0, 3, 6, 12, 15, 18]], [2, [2, 8, 11, 14, 20, 23]],
    ]);
  });
}

test('sparse partitioning keeps input order and stable ties in the last bucket', async t => {
  const sc = new SparkContext(new SparkConf().setMaster('local[4]'));
  t.after(() => sc.stop());
  const input = [[2, 'a'], [1, 'b'], [2, 'c'], [1, 'd']];
  const pairs = sc.parallelizePairs(input, 12);
  const target = () => 30;
  const empty = Array.from({ length: 30 }, () => []);
  assert.deepEqual(await pairs.partitionBy(31, target).collectPartitions(), [...empty, input]);
  const sorted = pairs.repartitionAndSortWithinPartitions(31, target);
  assert.deepEqual(await sorted.collectPartitions(), [...empty, [input[1], input[3], input[0], input[2]]]);
});

test('cancelling a merge stops before the next map output', async t => {
  const sc = new SparkContext(new SparkConf().setMaster('local[4]'));
  t.after(() => sc.stop());
  const controller = new AbortController();
  const reason = new Error('stop merging');
  let calls = 0;
  const pairs = sc.range(0, 24, 1, 24).mapToPair(() => [0, 1]);
  const result = pairs.reduceByKey((a, b) => {
    calls++;
    controller.abort(reason);
    return a + b;
  }, 1);
  await assert.rejects(result.collect({ signal: controller.signal }), error => error === reason);
  assert.equal(calls, 1);
});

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
