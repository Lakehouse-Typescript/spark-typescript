import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import {
  PartialResult, SparkConf, SparkContext, SparkWorkerServer, StorageLevel,
} from '../dist/index.js';
import { boundedCount, partialResult } from '../dist/partial-result.js';

for (const remote of [false, true]) {
  test(`disk and mixed persistence in ${remote ? 'remote' : 'local'} execution`, async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'spark-persist-'));
    const token = 'persistence-test-token-0123456789';
    const worker = remote ? await SparkWorkerServer.start({ authToken: token }) : undefined;
    const conf = new SparkConf({ master: remote ? 'remote' : 'local[2]' })
      .set('spark.local.dir', directory).set('spark.storage.memoryLimit', '1KiB');
    if (worker) conf.setExecutors([worker.url], token);
    const context = new SparkContext(conf);
    t.after(async () => {
      await context.stop();
      await worker?.close();
      await rm(directory, { recursive: true, force: true });
    });
    for (const level of [StorageLevel.DISK_ONLY, StorageLevel.MEMORY_AND_DISK]) {
      const visits = context.longAccumulator();
      const track = context.task((value) => { visits.add(1n); return value; }, { visits });
      const data = ['small', 'x'.repeat(4096)];
      const rdd = context.parallelize(data, 2).map(track);
      assert.equal(rdd.getStorageLevel(), StorageLevel.NONE);
      assert.equal(rdd.persist(level).getStorageLevel(), level);
      assert.equal(rdd.persist(level), rdd);
      assert.throws(() => rdd.persist(StorageLevel.MEMORY_ONLY), /unpersist/);
      assert.deepEqual(await rdd.collect(), data);
      assert.deepEqual(await rdd.collect(), data);
      assert.equal(visits.value(), 2n);
      const [cacheDirectory] = await readdir(directory);
      assert.match(cacheDirectory, /^spark-typescript-cache-/);
      const blocks = (await readdir(join(directory, cacheDirectory))).filter((name) => name.endsWith('.block'));
      assert.equal(blocks.length, level === StorageLevel.DISK_ONLY ? 2 : 1);
      rdd.unpersist();
      assert.equal(rdd.getStorageLevel(), StorageLevel.NONE);
      assert.deepEqual(await rdd.collect(), data);
      assert.equal(visits.value(), 4n);
      for (let attempt = 0; attempt < 200 && (await readdir(directory)).length > 0; attempt += 1) {
        await delay(5);
      }
      assert.deepEqual(await readdir(directory), []);
    }
    await context.stop();
    assert.deepEqual(await readdir(directory), []);
  });

  test(`approximate counts finish exactly in ${remote ? 'remote' : 'local'} execution`, async (t) => {
    const token = 'approximate-test-token-0123456789';
    const worker = remote
      ? await SparkWorkerServer.start({ authToken: token, maxResponseBytes: 8192 }) : undefined;
    const conf = new SparkConf({ master: remote ? 'remote' : 'local[3]' });
    if (worker) conf.setExecutors([worker.url], token);
    const context = new SparkContext(conf);
    t.after(async () => { await context.stop(); await worker?.close(); });
    const values = context.parallelize([{ a: 1, b: 2 }, { b: 2, a: 1 }, { a: 3 }], 3);
    const count = await values.countApprox(10_000);
    assert(count instanceof PartialResult);
    assert.equal(count.isInitialValueFinal, true);
    assert.deepEqual(count.initialValue, { mean: 3, confidence: 1, low: 3, high: 3 });
    assert.deepEqual(await count.getFinalValue(), count.initialValue);
    const grouped = await values.countByValueApprox(10_000);
    assert.equal(grouped.isInitialValueFinal, true);
    const entries = [...await grouped.getFinalValue()];
    assert.deepEqual(entries.map(([, bound]) => bound.mean).toSorted(), [1, 2]);
    assert(entries.every(([, bound]) => bound.confidence === 1 && bound.low === bound.high));
    const byKey = await context.parallelizePairs([['a', 1], ['a', 2], ['b', 3]], 2)
      .countByKeyApprox(10_000);
    assert.deepEqual([...await byKey.getFinalValue()].map(([key, bound]) => [key, bound.mean]).toSorted(),
      [['a', 2], ['b', 1]]);
    // A count per row exceeds 8 KiB. Grouping on the worker leaves two counts.
    const pairs = context.range(0, 1024, 1, 1)
      .mapToPair(context.task(i => [i % 2 ? ['a', 1] : { a: 1 }, i]));
    const repeated = await pairs.countByKeyApprox(10_000);
    const exact = { mean: 512, confidence: 1, low: 512, high: 512 };
    assert.deepEqual([...await repeated.getFinalValue()], [[{ a: 1 }, exact], [['a', 1], exact]]);
    const mixed = await context.parallelize([{}, 'o{}', {}, 'o{}', 0, -0, NaN, NaN], 1)
      .countByValueApprox(10_000);
    assert.deepEqual([...await mixed.getFinalValue()].map(([key, bound]) => [key, bound.mean]),
      [[{}, 2], ['o{}', 2], [0, 2], [NaN, 2]]);
    assert.deepEqual((await context.emptyRDD().countApprox(1000)).initialValue,
      { mean: 0, confidence: 1, low: 0, high: 0 });
    await assert.rejects(values.countApprox(-1), /timeout/);
    await assert.rejects(values.countByValueApprox(10, NaN), /confidence/);
  });

  test(`cartesian counts preserve partition sizes in ${remote ? 'remote' : 'local'} execution`, async t => {
    const token = 'cartesian-partition-counts-test';
    const worker = remote ? await SparkWorkerServer.start({ authToken: token, maxResponseBytes: 8192 }) : undefined;
    const conf = new SparkConf({ master: remote ? 'remote' : 'local[2]' });
    if (worker) { conf.setExecutors([worker.url], token); }
    const context = new SparkContext(conf);
    t.after(async () => { await context.stop(); await worker?.close(); });
    const length = 2n ** 65n + 7n;
    const huge = context.range(5n, 5n - 3n * length, -3n, 3);
    const pairs = huge.cartesian(context.range(0n, 5n, 1n, 2));
    const options = { signal: AbortSignal.timeout(5000) };
    assert.equal(await pairs.count(options), length * 5n);
    assert.throws(() => pairs.checkpoint(), /before an RDD is evaluated/);
    assert.throws(() => huge.checkpoint(), /before an RDD is evaluated/);
    const offsets = pairs.zipWithIndex().mapPartitions(context.task(async function* (rows) {
      for await (const [, index] of rows) { yield index; break; }
    }));
    const expected = [];
    for (let i = 0n; i < 3n; i++) {
      const start = length * i / 3n;
      const size = length * (i + 1n) / 3n - start;
      expected.push(5n * start, 5n * start + 2n * size);
    }
    assert.deepEqual(await offsets.collect({ signal: AbortSignal.timeout(10000) }), expected);

    const left = context.range(0, 7, 1, 3).filter(context.task(i => i >= 3));
    const right = context.parallelize([1, 2, 3], 2).flatMap(context.task(i => [i, -i]));
    const filtered = left.cartesian(right);
    assert.equal(await filtered.count(), 24n);
    assert.equal((await (await filtered.countApprox(5000)).getFinalValue()).mean, 24);
    assert.equal(await filtered.cartesian(context.range(0, 2, 1, 1)).count(), 48n);
    assert.equal(await context.emptyRDD(2).cartesian(right).count(), 0n);
    assert.equal(await left.cartesian(context.emptyRDD()).count(), 0n);
    const probe = context.range(0, 2, 1, 1).map(context.task(i => {
      if (i) { throw new Error('unused left tail'); }
      return i;
    }));
    assert.equal(await probe.cartesian(context.emptyRDD(1)).count(), 0n);
    assert.equal(await context.emptyRDD(1).cartesian(probe).count(), 0n);
    const single = context.range(0, 1, 1, 1);
    assert.equal(await single.cartesian(probe).cartesian(context.emptyRDD(1)).count(), 0n);
    assert.equal(await probe.cartesian(single).cartesian(context.emptyRDD(1)).count(), 0n);
    assert.equal(await context.range(0, 5, 1, 1).filter(context.task(i => i % 2 === 0))
      .cartesian(right).count(), 18n);
    const fresh = left.cartesian(right);
    await assert.rejects(fresh.count({ signal: AbortSignal.abort() }), { name: 'AbortError' });
    fresh.checkpoint();
  });

  test(`range counts and indexes use bigint boundaries in ${remote ? 'remote' : 'local'} execution`, async t => {
    const token = 'range-operations-loopback-test';
    const worker = remote ? await SparkWorkerServer.start({ authToken: token }) : undefined;
    const conf = new SparkConf({ master: remote ? 'remote' : 'local[2]' });
    if (worker) conf.setExecutors([worker.url], token);
    const context = new SparkContext(conf);
    t.after(async () => { await context.stop(); await worker?.close(); });
    const options = { signal: AbortSignal.timeout(5000) };
    const length = 2n ** 65n + 7n;
    const huge = context.range(5n, 5n - 3n * length, -3n, 3);
    assert.equal(await huge.count(options), length);
    assert.throws(() => huge.checkpoint(), /before an RDD is evaluated/);
    assert.equal((await (await huge.countApprox(5000, 0.95, options)).getFinalValue()).mean, Number(length));
    const starts = huge.zipWithIndex().mapPartitions(context.task(async function* (rows) {
      for await (const row of rows) { yield row; break; }
    }));
    const before = worker?.completedTaskCount;
    assert.deepEqual(await starts.collect(options), [0n, length / 3n, 2n * length / 3n]
      .map(index => [5n - index * 3n, index]));
    if (worker) assert.equal(worker.completedTaskCount - before, 3);

    const visits = context.longAccumulator();
    const mapped = context.range(0, 20, 1, 4)
      .map(context.task(i => { visits.add(1n); return i; }, { visits }));
    assert.deepEqual(await mapped.zipWithIndex().take(1), [[0, 0n]]);
    assert.throws(() => mapped.checkpoint(), /before an RDD is evaluated/);
    assert.equal(visits.value(), 1n);
    assert.deepEqual(await context.parallelize([2, 4], 5).zipWithIndex().collect(), [[2, 0n], [4, 1n]]);
    const filtered = context.range(0, 12, 1, 4).filter(context.task(i => i === 4 || i >= 10));
    assert.deepEqual(await filtered.zipWithIndex().collect(), [[4, 0n], [10, 1n], [11, 2n]]);
    assert.equal(await mapped.count(), 20n);
    assert.equal(visits.value(), 21n);
  });
}

test('approximate results return before a slow partition and finish after it', async (t) => {
  const context = new SparkContext(new SparkConf({ master: 'local[2]' }));
  const release = Promise.withResolvers();
  t.after(async () => { release.resolve(); await context.stop(); });
  const values = context.parallelize(['a', 'b'], 2).mapPartitionsWithIndex(async function* (index, rows) {
    if (index === 1) await release.promise;
    yield* rows;
  });
  const partial = await values.countApprox(50);
  assert.equal(partial.isInitialValueFinal, false);
  assert.equal(partial.initialValue.mean, 2);
  assert(partial.initialValue.low <= 2 && partial.initialValue.high >= 2);
  const grouped = await values.map(id => ({ id })).countByValueApprox(50);
  assert.equal(grouped.isInitialValueFinal, false);
  const keys = [...grouped.initialValue.keys()];
  assert.deepEqual(keys, [{ id: 'a' }]);
  keys[0].id = 'changed';
  release.resolve();
  assert.deepEqual(await partial.getFinalValue(), { mean: 2, confidence: 1, low: 2, high: 2 });
  assert.deepEqual([...await grouped.getFinalValue()].map(([key, bound]) => [key.id, bound.mean]).toSorted(),
    [['a', 1], ['b', 1]]);
});

test('approximate actions propagate cancellation after the initial result', async (t) => {
  const context = new SparkContext(new SparkConf({ master: 'local[1]' }));
  const release = Promise.withResolvers();
  const controller = new AbortController();
  t.after(async () => { release.resolve(); await context.stop(); });
  const values = context.parallelize([1], 1).map(async (value) => { await release.promise; return value; });
  const result = await values.countApprox(0, 0.95, { signal: controller.signal });
  assert.equal(result.isInitialValueFinal, false);
  assert.equal(result.initialValue.high, Infinity);
  controller.abort(new Error('cancelled'));
  await assert.rejects(result.getFinalValue(), /cancelled/);
  release.resolve();
});

test('bounded counts handle confidence edges and large means', async () => {
  assert.deepEqual(boundedCount(0n, 0, 2, 0.95), { mean: 0, confidence: 0, low: 0, high: Infinity });
  assert.deepEqual(boundedCount(0n, 1, 2, 0.95), { mean: 0, confidence: 0, low: 0, high: Infinity });
  assert.deepEqual(boundedCount(2n, 1, 2, 1), { mean: 4, confidence: 1, low: 2, high: Infinity });
  assert.deepEqual(boundedCount(1n, 1, 2, 0.95), { mean: 2, confidence: 0.95, low: 1, high: 4 });
  const large = boundedCount(2_000_000n, 1, 2, 0.95);
  assert(large.low < large.mean && large.high > large.mean);
  const median = boundedCount(10n, 1, 2, 0);
  assert.equal(median.low, median.high);
  await assert.rejects(partialResult(100, 0.5, async () => { throw new Error('failed'); }, () => 1), /failed/);
});

test('disk cache recovers missing blocks and closes during computation', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-persist-race-'));
  const context = new SparkContext(new SparkConf({ master: 'local[1]' }).set('spark.local.dir', directory));
  t.after(async () => { await context.stop(); await rm(directory, { recursive: true, force: true }); });
  let calls = 0;
  const data = context.parallelize([1], 1).map((value) => { calls += 1; return value; })
    .persist(StorageLevel.DISK_ONLY);
  await data.collect();
  const [cacheDirectory] = await readdir(directory);
  const [block] = (await readdir(join(directory, cacheDirectory))).filter((name) => name.endsWith('.block'));
  await rm(join(directory, cacheDirectory, block));
  assert.deepEqual(await data.collect(), [1]);
  assert.equal(calls, 2);
  data.unpersist();
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  const running = context.parallelize([2], 1).map(async (value) => {
    started.resolve(); await release.promise; return value;
  }).persist(StorageLevel.DISK_ONLY);
  const job = running.collect();
  await started.promise;
  running.unpersist();
  release.resolve();
  assert.deepEqual(await job, [2]);
  assert.throws(() => data.persist({}), /Unsupported storage level/);
  await assert.rejects(context.parallelize([() => 1], 1).persist(StorageLevel.DISK_ONLY).collect(),
    /serializable/);
});
