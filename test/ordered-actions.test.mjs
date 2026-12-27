import assert from 'node:assert/strict';
import test from 'node:test';
import { SparkConf, SparkContext, SparkWorkerServer } from '../dist/index.js';

for (const remote of [false, true]) {
  test(`ordered actions keep the first tied rows in ${remote ? 'remote' : 'local'} execution`, async (t) => {
    const token = 'ordered-actions-loopback-test';
    const worker = remote ? await SparkWorkerServer.start({ authToken: token }) : undefined;
    const conf = new SparkConf({ master: remote ? 'remote' : 'local[3]' });
    if (worker) conf.setExecutors([worker.url], token);
    const context = new SparkContext(conf);
    t.after(async () => { await context.stop(); await worker?.close(); });
    const compare = context.task((a, b) => a.score - b.score);
    const input = Array.from({ length: 71 }, (_, id) => ({ score: (id * 37) % 5, id }));
    for (const partitions of [1, 4]) {
      const rows = context.parallelize(input, partitions);
      for (const limit of [1, 7, 19, 80]) {
        assert.deepEqual(await rows.takeOrdered(limit, compare), input.toSorted(compare).slice(0, limit));
        assert.deepEqual(await rows.top(limit, compare),
          input.toSorted((a, b) => compare(b, a)).slice(0, limit));
      }
    }
    const rows = context.parallelize(input, 3);
    assert.deepEqual(await rows.min(compare), input[0]);
    assert.deepEqual(await rows.max(compare), input[2]);
    const improving = Array.from({ length: 11 }, (_, id) => ({ id, score: id }));
    const tied = improving.concat({ id: 11, score: 10 }, { id: 12, score: 9 });
    for (const data of [improving, tied]) {
      assert.deepEqual(await context.parallelize(data, 1).top(3, compare),
        data.toSorted((a, b) => b.score - a.score).slice(0, 3));
    }
    await assert.rejects(rows.takeOrdered(3, context.task(() => NaN)), { code: 'INVALID_ARGUMENT' });
    await assert.rejects(rows.top(3, context.task(() => 'bad')), { code: 'INVALID_ARGUMENT' });

    const length = 2n ** 65n + 7n;
    const huge = context.range(0n, length, 1n, 4);
    const options = { signal: AbortSignal.timeout(5000) };
    assert.deepEqual(await huge.top(2, undefined, options), [length - 1n, length - 2n]);
    assert.equal(await huge.min(undefined, options), 0n);
    const descending = context.range(10, -6, -3, 4);
    assert.deepEqual(await descending.takeOrdered(3), [-5, -2, 1]);
    assert.deepEqual(await descending.top(10), [10, 7, 4, 1, -2, -5]);
    assert.deepEqual(await context.range(0, -1).top(2), []);
    const magnitude = context.task((a, b) => Math.abs(a) - Math.abs(b));
    assert.deepEqual(await descending.takeOrdered(3, magnitude), [1, -2, 4]);
    assert.equal(await descending.map(context.task(value => -value)).max(), 5);
    assert.deepEqual(await descending.filter(context.task(value => value < 0)).top(2), [-2, -5]);
  });
}

test('large ordered results preserve ties through the interruptible sort', async (t) => {
  const context = new SparkContext(new SparkConf({ master: 'local[2]' }));
  t.after(() => context.stop());
  const input = Array.from({ length: 17000 }, (_, i) => i);
  const compare = (a, b) => a % 17 - b % 17;
  const rows = context.parallelize(input, 1);
  assert.deepEqual(await rows.top(16500, compare), input.toSorted((a, b) => compare(b, a)).slice(0, 16500));
});

test('ties follow partition order even when the first partition finishes last', async (t) => {
  const context = new SparkContext(new SparkConf({ master: 'local[3]' }));
  t.after(() => context.stop());
  const gate = Promise.withResolvers();
  const rows = context.range(0, 9, 1, 3).map(async value => {
    if (value === 0) await gate.promise;
    if (value === 8) gate.resolve();
    return { value, score: value % 3 };
  });
  const byScore = (a, b) => a.score - b.score;
  const first = await rows.takeOrdered(4, byScore, { signal: AbortSignal.timeout(5000) });
  assert.deepEqual(first.map(row => row.value), [0, 3, 6, 1]);
});

test('failed attempts contribute no ordered candidates', async (t) => {
  const context = new SparkContext(new SparkConf({ master: 'local[2, 2]' }));
  t.after(() => context.stop());
  let attempt = 0;
  const rows = context.range(0, 2, 1, 2).mapPartitionsWithIndex(function* (partition) {
    if (partition === 0 && ++attempt === 1) {
      yield -1;
      throw new Error('retry');
    }
    yield partition;
  });
  assert.deepEqual(await rows.takeOrdered(2), [0, 1]);
});
