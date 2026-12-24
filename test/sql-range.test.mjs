import assert from 'node:assert/strict';
import test from 'node:test';
import { SparkSession } from '../dist/sql.js';

test('range uses exact metadata only on the original frame', async t => {
  const spark = new SparkSession();
  t.after(() => spark.stop());
  const min = -(1n << 63n);
  const max = (1n << 63n) - 1n;
  const rdd = spark.sparkContext.range(min, max, 1n, 1);
  assert.equal(await rdd.count(), (1n << 64n) - 1n);
  assert.deepEqual(await rdd.take(3), [min, min + 1n, min + 2n]);
  const wide = spark.range(min, max);
  assert.equal(await wide.count(), (1n << 64n) - 1n);
  assert.deepEqual(await wide.limit(3).collect(), [[min], [min + 1n], [min + 2n]]);
  assert.deepEqual(await spark.range(max, max - 5n, -2).collect(), [[max], [max - 2n], [max - 4n]]);
  assert.equal(await spark.range(10).filter('id > 5').count(), 4n);
  assert.equal(await spark.range(10).limit(2).count(), 2n);
  assert.deepEqual(await spark.range(0, 10, -1).collect(), []);
  assert.deepEqual(await spark.range(3).columns(), ['id']);
});

test('partitioned and vectorized ranges return identical ordered rows', async t => {
  const spark = new SparkSession();
  t.after(() => spark.stop());
  const expected = [[7n], [4n], [1n], [-2n]];
  for (const partitions of [undefined, 1, 3, 7]) {
    const frame = spark.range(7, -4, -3, partitions);
    assert.equal(await frame.count(), 4n);
    assert.deepEqual(await frame.collect(), expected);
  }
  const batches = [];
  for await (const batch of spark.range(9).toColumnBatches({batchSize: 4})) {
    batches.push([batch.rowCount, batch.vectors[0].get(0)]);
  }
  assert.deepEqual(batches, [[4, 0n], [4, 4n], [1, 8n]]);
});

test('range validates bounds, partition counts and stopped sessions', async () => {
  const spark = new SparkSession();
  try {
    assert.throws(() => spark.range(1.2), /safe integers/);
    assert.throws(() => spark.range(2 ** 53), /safe integers/);
    assert.throws(() => spark.range(1n << 63n), /64-bit/);
    assert.throws(() => spark.range(0, 4, 0), /zero/);
    assert.throws(() => spark.range(0, 4, 1, 0), /Partition count/);
    const frame = spark.range(5);
    await spark.stop();
    await assert.rejects(frame.count(), /stopped/);
  } finally {
    if (!spark.sparkContext.isStopped) await spark.stop();
  }
});
