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
    const descending = context.range(10, -6, -3, 4);
    const scanned = context.parallelize([10, 7, 4, 1, -2, -5], 4);
    const summary = await descending.stats();
    assert.equal(summary.count(), 6n);
    assert.equal(summary.min(), -5);
    assert.equal(summary.max(), 10);
    assert.equal(summary.sum(), 15);
    assert.equal(summary.mean(), 2.5);
    assert.equal(summary.variance(), 26.25);
    assert.equal(summary.sampleVariance(), 31.5);
    assert.equal(summary.stdev(), Math.sqrt(26.25));
    assert.equal(summary.sampleStdev(), Math.sqrt(31.5));
    for (const buckets of [4, [-Infinity, -2, 0.5, 4, Infinity], [-2.5, 1, 7], [1.5, 3.5]]) {
      assert.deepEqual(await descending.histogram(buckets), await scanned.histogram(buckets));
    }
    const limit = Number.MAX_SAFE_INTEGER;
    for (const partitions of [1, 2, 4]) {
      // Nine terms centered on -3. Adding as doubles loses units before cancellation.
      const range = context.range(-limit, limit, Math.floor(limit / 4), partitions);
      assert.equal(await range.sum(), -27);
      const stats = await range.stats();
      assert.equal(stats.sum(), -27);
      assert.equal(stats.mean(), -3);
    }
    const cached = context.range(-limit, limit, Math.floor(limit / 4), 2).cache();
    assert.equal(await cached.sum(), -27);
    assert.equal((await cached.stats()).sum(), -27);
    cached.unpersist();
    const wide = context.range(-limit, limit, 1, 2);
    const before = worker?.completedTaskCount;
    const wideStats = await wide.stats({ signal: AbortSignal.timeout(5000) });
    assert.equal(wideStats.count(), 2n * BigInt(limit));
    assert.equal(wideStats.sum(), -limit);
    assert.equal(wideStats.mean(), -0.5);
    assert.equal(wideStats.min(), -limit);
    assert.equal(wideStats.max(), limit - 1);
    assert.equal(await wide.sum({ signal: AbortSignal.timeout(5000) }), -limit);
    if (worker) assert.equal(worker.completedTaskCount - before, 4);
    assert.throws(() => wide.checkpoint(), /before an RDD is evaluated/);
    await assert.rejects(wide.stats({ signal: AbortSignal.abort() }), { name: 'AbortError' });
    await assert.rejects(wide.sum({ signal: AbortSignal.abort() }), { name: 'AbortError' });
    const edges = [-Infinity, 1, limit - 1];
    assert.deepEqual(await wide.histogram(edges, { signal: AbortSignal.timeout(5000) }),
      [edges, [BigInt(limit) + 1n, BigInt(limit) - 1n]]);
    assert.deepEqual(await wide.histogram(1, { signal: AbortSignal.timeout(5000) }),
      [[-limit, limit - 1], [2n * BigInt(limit)]]);
    await assert.rejects(wide.histogram(2, { signal: AbortSignal.abort() }), { name: 'AbortError' });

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

    for (const partitions of [1, 2, 3]) {
      for (const [input, check] of numericCases()) {
        check(await context.parallelize(input, partitions).stats());
      }
    }
  });
}

test('range statistics handle empty and single rows and remain mutable', async (t) => {
  const context = new SparkContext(new SparkConf({ master: 'local[2]' }));
  t.after(() => context.stop());
  const empty = await context.range(1, 0).stats();
  assert.equal(empty.count(), 0n);
  assert.equal(empty.sum(), 0);
  assert.equal(empty.min(), Infinity);
  assert.equal(empty.max(), -Infinity);
  assert.ok(Number.isNaN(empty.mean()));
  assert.ok(Number.isNaN(empty.variance()));
  const single = await context.range(-3, -4, -5, 4).stats();
  assert.equal(single.variance(), 0);
  assert.ok(Number.isNaN(single.sampleVariance()));
  single.add(3);
  assert.equal(single.mean(), 0);
  assert.equal(single.variance(), 9);
  assert.equal(single.sampleVariance(), 18);
  const zero = await context.range(0, 1).stats();
  assert.equal(zero.add(2e-200).stdev(), 1e-200);

  const max = Number.MAX_SAFE_INTEGER;
  const high = await context.range(max - 20, max).stats();
  assert.equal(high.mean(), max - 11); // midpoint rounds to the nearest even integer
  assert.equal(high.variance(), 33.25);
  high.add(max);
  assert.equal(high.mean(), max - 10);
  assert.equal(high.variance(), 110 / 3);
  const mapped = context.range(0, 6).map(i => i * i);
  assert.equal(await mapped.sum(), 55);
  assert.equal((await mapped.stats()).max(), 25);
  await assert.rejects(context.range(0n, 3n).stats(), /number values/);
  await assert.rejects(context.range(0n, 3n).sum(), /number values/);
});

test('range histograms preserve empty, constant and rounded buckets', async (t) => {
  const context = new SparkContext(new SparkConf({ master: 'local[2]' }));
  t.after(() => context.stop());
  const empty = context.range(1, 1);
  assert.deepEqual(await empty.histogram(2), [[], []]);
  assert.deepEqual(await empty.histogram([0, 1, 2]), [[0, 1, 2], [0n, 0n]]);
  assert.deepEqual(await context.range(3, 4).histogram(5), [[3, 3], [1n]]);
  const max = Number.MAX_SAFE_INTEGER;
  const narrow = context.range(max - 2, max);
  assert.deepEqual(await narrow.histogram(8), await context.parallelize([max - 2, max - 1]).histogram(8));
  await assert.rejects(narrow.histogram([1, 1]), /strictly increasing/);
  await assert.rejects(context.range(0n, 2n).histogram(2), /number values/);
  const mapped = context.range(0, 4).map(value => 2 * value);
  assert.deepEqual(await mapped.histogram([0, 2, 6]), [[0, 2, 6], [1n, 3n]]);
});

test('automatic histogram edges stay on exact integers across a wide span', async t => {
  const context = new SparkContext();
  t.after(() => context.stop());
  const limit = Number.MAX_SAFE_INTEGER;
  const step = 4_503_599_627_370_493;
  const edges = [-limit, -step - 5, -5, step - 5, limit - 10];
  const range = context.range(-limit, limit - 9, step, 3);
  for (const rows of [range, context.parallelize(edges, 3)]) {
    assert.deepEqual(await rows.histogram(4), [edges, [1n, 1n, 1n, 2n]]);
  }
  assert.deepEqual(await context.parallelize([1 - limit, 0, limit], 2).histogram(2),
    [[1 - limit, 0.5, limit], [2n, 1n]]);
});

function numericCases() {
  const max = Number.MAX_VALUE;
  const a = 8_000_000_000_000_007;
  return [
    // Both exact averages are a + 0.2. Rounding the total first gives a - 1.
    [[a, a, a, a, a + 1], s => assert.equal(s.mean(), a)],
    [[a - 2, a, a, a + 1, a + 2], s => assert.equal(s.mean(), a)],
    [[-a, -a, -a, -a, -a - 1], s => assert.equal(s.mean(), -a)],
    [[max, max, -max, -max, 4 * Number.MIN_VALUE], s => assert.equal(s.mean(), Number.MIN_VALUE)],
    [[...Array(12).fill(max), ...Array(12).fill(-max)], s => {
      assert.ok(Math.abs(s.stdev() / max - 1) < 1e-15);
      assert.equal(s.sampleStdev(), Infinity);
    }],
    [[1, NaN], s => {
      assert.ok(Number.isNaN(s.mean()));
      assert.ok(Number.isNaN(s.stdev()));
    }],
    [[0.1, 0.1, 0.1], s => {
      assert.equal(s.mean(), 0.1);
      assert.equal(s.variance(), 0);
    }],
    [[1e16, 1, -1e16], s => {
      assert.equal(s.mean(), 1 / 3);
      assert.equal(s.sum(), 0);
    }],
    [[1e16, 1e16 + 2], s => {
      assert.equal(s.variance(), 1);
      assert.equal(s.sampleVariance(), 2);
    }],
    [[1e16, 1e16 + 2, 1e16 + 4, 1e16 + 6], s => {
      assert.equal(s.mean(), 1e16 + 4);
      assert.equal(s.variance(), 5);
    }],
    [[1e154, -1e154], s => {
      assert.equal(s.variance(), 1e308);
      assert.equal(s.stdev(), 1e154);
      assert.equal(s.sampleVariance(), Infinity);
      assert.ok(Math.abs(s.sampleStdev() / 1e154 - Math.SQRT2) < 1e-15);
    }],
    [[max, max, -max], s => {
      assert.ok(Math.abs(s.mean() / (max / 3) - 1) < 1e-15);
      assert.ok(Math.abs(s.stdev() / max - Math.sqrt(8 / 9)) < 1e-15);
      assert.equal(s.variance(), Infinity);
    }],
    [[max, max, -max, -max, 1], s => assert.equal(s.mean(), 0.2)],
    [[1, max, max], s => assert.equal(s.mean(), (max / 3) * 2)],
    [[max, max, 1, -max, -max], s => assert.equal(s.mean(), 0.2)],
    [[max, max, max, -max, -max, -max], s => assert.equal(s.mean(), 0)],
    [[0, 2e-200], s => {
      assert.equal(s.stdev(), 1e-200);
      assert.equal(s.variance(), 0);
    }],
    [[0, Infinity, 2], s => {
      assert.equal(s.mean(), Infinity);
      assert.ok(Number.isNaN(s.variance()));
    }],
    [[Infinity, -Infinity], s => {
      assert.ok(Number.isNaN(s.mean()));
      assert.ok(Number.isNaN(s.stdev()));
    }],
  ];
}

test('StatCounter retains small differences and handles extreme magnitudes', () => {
  for (const [input, check] of numericCases()) check(new StatCounter(input));
});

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
