import assert from 'node:assert/strict';
import test from 'node:test';

import { SparkConf, SparkContext, SparkWorkerServer } from '../dist/index.js';
import { compareValues } from '../dist/ordering.js';

for (const mode of ['local', 'remote']) {
  test(`sortByKey keeps equal ${mode} keys in one range`, { timeout: 10000 }, async (t) => {
    const token = 'sort-range-test-token-0123456789';
    const worker = mode === 'remote' ? await SparkWorkerServer.start({ authToken: token }) : undefined;
    const conf = new SparkConf().setMaster(worker ? 'remote' : 'local[3]');
    if (worker) conf.setExecutors([worker.url], token);
    const context = new SparkContext(conf);
    t.after(async () => { await context.stop(); await worker?.close(); });

    const rows = Array.from({ length: 800 }, (_, index) => [
      index % 10 === 0 ? String(index % 7) : 'common', index,
    ]);
    const compare = context.task((left, right) => left.localeCompare(right));
    for (const ascending of [true, false]) {
      const partitions = await context.parallelizePairs(rows, 5)
        .sortByKey(ascending, 4, compare).collectPartitions();
      const seen = new Map();
      const flattened = partitions.flat();
      assert.equal(flattened.length, rows.length);
      assert.deepEqual(flattened.map(([, value]) => value).sort((a, b) => a - b),
        rows.map(([, value]) => value));
      for (let index = 0; index < partitions.length; index += 1) {
        for (const [key] of partitions[index]) {
          if (seen.has(key)) assert.equal(seen.get(key), index);
          else seen.set(key, index);
        }
      }
      for (let index = 1; index < flattened.length; index += 1) {
        const order = compare(flattened[index - 1][0], flattened[index][0]);
        assert(ascending ? order <= 0 : order >= 0);
      }
    }

    const equal = await context.parallelizePairs([['x', 1], ['x', 2], ['x', 3]], 3)
      .sortByKey(true, 3).collectPartitions();
    assert.deepEqual(equal.map((partition) => partition.length), [3, 0, 0]);

    const invalidCompare = context.task(() => NaN);
    for (const partitions of [1, 3]) {
      await assert.rejects(context.parallelizePairs([['a', 1], ['b', 2]], 2)
        .sortByKey(true, partitions, invalidCompare).collect(), /comparator must return/);
    }

    const visits = context.longAccumulator();
    const record = context.task((value) => { visits.add(1n); return value; }, { visits });
    const cached = context.parallelizePairs([['b', 2], ['a', 1], ['c', 3]], 3)
      .mapValues(record).cache();
    assert.deepEqual(await cached.sortByKey(true, 3).keys().collect(), ['a', 'b', 'c']);
    assert.equal(visits.value(), 3n);
  });
}

test('sorting mixed keys preserves rows and ranges across execution modes', async (t) => {
  const token = 'sort-property-test-token-0123456789';
  const worker = await SparkWorkerServer.start({ authToken: token });
  const contexts = [
    new SparkContext(new SparkConf().setMaster('local[3]')),
    new SparkContext(new SparkConf().setMaster('remote').setExecutors([worker.url], token)),
  ];
  t.after(async () => {
    await Promise.all(contexts.map((context) => context.stop()));
    await worker.close();
  });
  let state = 817239;
  const random = () => {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
    return state / 0x1_0000_0000;
  };
  const keys = [undefined, null, false, true, -Infinity, -3, -0, 0, 2, Infinity,
    NaN, 1n, 4n, '', 'a', 'z', new Date(0), new Date(1)];
  for (let round = 0; round < 16; round += 1) {
    const length = Math.floor(random() * 70);
    const partitions = 1 + Math.floor(random() * 6);
    const inputPartitions = 1 + Math.floor(random() * 5);
    const ascending = random() < 0.5;
    const pairs = Array.from({ length }, (_, index) => [keys[Math.floor(random() * keys.length)], index]);
    for (const context of contexts) {
      const result = await context.parallelizePairs(pairs, inputPartitions)
        .sortByKey(ascending, partitions).collectPartitions();
      const rows = result.flat();
      assert.deepEqual(rows.map(([, index]) => index).sort((a, b) => a - b),
        pairs.map(([, index]) => index));
      for (let index = 1; index < rows.length; index += 1) {
        const order = compareValues(rows[index - 1][0], rows[index][0]);
        assert(ascending ? order <= 0 : order >= 0);
      }
      const ranges = new Map();
      for (let partition = 0; partition < result.length; partition += 1) {
        for (const [key] of result[partition]) {
          const identity = key instanceof Date ? `date:${key.getTime()}`
            : typeof key === 'number' && Object.is(key, -0) ? 'number:-0' : `${typeof key}:${String(key)}`;
          if (ranges.has(identity)) assert.equal(ranges.get(identity), partition);
          else ranges.set(identity, partition);
        }
      }
    }
  }
});
