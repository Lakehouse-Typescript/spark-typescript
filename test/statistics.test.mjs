import assert from 'node:assert/strict';
import test from 'node:test';
import { SparkConf, SparkContext, SparkWorkerServer, StatCounter } from '../dist/index.js';

for (const remote of [false, true]) {
  test(`numeric actions in ${remote ? 'remote' : 'local'} execution`, async (t) => {
    const token = 'statistics-test-token-0123456789';
    const worker = remote ? await SparkWorkerServer.start({ authToken: token }) : undefined;
    const conf = new SparkConf({ master: remote ? 'remote' : 'local[3]' });
    if (worker) conf.setExecutors([worker.url], token);
    const context = new SparkContext(conf);
    t.after(async () => { await context.stop(); await worker?.close(); });
    const values = context.parallelize([1, 2, 3, 4], 3);
    const stats = await values.stats();
    assert.equal(stats.count(), 4n);
    assert.equal(stats.sum(), 10);
    assert.equal(stats.mean(), 2.5);
    assert.equal(stats.min(), 1);
    assert.equal(stats.max(), 4);
    assert.equal(stats.variance(), 1.25);
    assert.equal(stats.sampleVariance(), 5 / 3);
    assert.equal(stats.stdev(), Math.sqrt(1.25));
    assert.equal(stats.sampleStdev(), Math.sqrt(5 / 3));
    assert.equal(await values.sum(), 10);
    assert.equal(await values.mean(), 2.5);
    assert.equal(await values.variance(), 1.25);
    assert.equal(await values.sampleVariance(), 5 / 3);
    assert.equal(await values.stdev(), Math.sqrt(1.25));
    assert.equal(await values.sampleStdev(), Math.sqrt(5 / 3));
    assert.deepEqual(await values.histogram(3), [[1, 2, 3, 4], [1n, 1n, 2n]]);
    assert.deepEqual(await values.histogram([0, 2, 4]), [[0, 2, 4], [1n, 3n]]);
    assert.deepEqual(await context.parallelize([2, 2], 2).histogram(5), [[2, 2], [2n]]);
    const narrow = await context.parallelize([1, 1 + Number.EPSILON], 2).histogram(4);
    assert.equal(narrow[1].reduce((sum, count) => sum + count, 0n), 2n);
    assert(Number.isNaN((await context.parallelize([NaN], 1).stats()).variance()));
    assert.deepEqual(await context.emptyRDD().histogram(2), [[], []]);
    assert.equal(await context.emptyRDD().sum(), 0);
    assert(Number.isNaN(await context.emptyRDD().mean()));
    assert(Number.isNaN((await context.parallelize([1], 1).stats()).sampleVariance()));
    await assert.rejects(values.histogram(0), /bucket count/);
    await assert.rejects(values.histogram([0, 2, 2]), /strictly increasing/);
    await assert.rejects(context.parallelize(['bad'], 1).stats(), /number values/);
    await assert.rejects(context.parallelize(['bad'], 1).sum(), /number values/);

    // Summation keeps the same partition boundaries and floating-point order as stats().
    const mixed = context.parallelize([1e16, 1, -1e16, 1], 2).map(context.task(async value => value));
    assert.equal(await mixed.sum(), 0);
    assert.equal(await mixed.sum(), (await mixed.stats()).sum());
    assert(Number.isNaN(await context.parallelize([Infinity, -Infinity], 2).sum()));

    const uneven = context.parallelize([-1, 0, 1, 1.5, 2, 99, 100, 101, NaN], 3);
    assert.deepEqual(await uneven.histogram([0, 1, 2, 100]), [[0, 1, 2, 100], [1n, 2n, 3n]]);
    const tiny = context.parallelize([0, Number.MIN_VALUE, 2 * Number.MIN_VALUE], 2);
    assert.deepEqual((await tiny.histogram(2))[1], [1n, 2n]);
  });
}

test('statistics remain stable for values with a large offset', () => {
  const stats = new StatCounter([1e12 + 1, 1e12 + 2, 1e12 + 3, 1e12 + 4]);
  assert.equal(stats.mean(), 1e12 + 2.5);
  assert.equal(stats.variance(), 1.25);
  assert.throws(() => stats.add('bad'), /number values/);
});

test('a failed numeric summary closes its input and preserves the original error', async (t) => {
  const context = new SparkContext(new SparkConf({ master: 'local[1]' }));
  t.after(() => context.stop());
  let closed = false;
  const values = context.range(0, 1).mapPartitions(async function* () {
    try {
      yield 1;
      yield 'bad';
      assert.fail('read past an invalid numeric row');
    } finally {
      closed = true;
      throw new Error('cleanup failed');
    }
  });
  await assert.rejects(values.sum(), /number values/);
  assert.equal(closed, true);
});
