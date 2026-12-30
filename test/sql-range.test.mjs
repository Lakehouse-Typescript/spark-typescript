import assert from 'node:assert/strict';
import test from 'node:test';
import { SparkSession } from '../dist/sql.js';
import { rangeTableProvider } from 'spark-typescript/columnar';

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

test('range aggregates and ordered limits reach the provider without scanning the full range', async t => {
  const spark = new SparkSession();
  t.after(() => spark.stop());
  const source = rangeTableProvider(0n, 1_000_000_000n);
  const scan = source.scan;
  source.scan = request => {
    assert.equal(request.partitionTopN?.capacity, 3, 'unexpected full scan');
    return scan(request);
  };
  spark.registerTable('ordered`ids', source);
  const ids = spark.table('ordered`ids');
  assert.deepEqual(await ids.agg('sum(id)', 'avg(id)').collect(), [[499999999500000000n, 499999999.5]]);
  assert.deepEqual(await ids.groupBy().sum('id').collect(), [[499999999500000000n]]);
  assert.deepEqual(await ids.orderBy('id DESC -- largest first').limit(3).collect(),
    [[999999999n], [999999998n], [999999997n]]);
  assert.deepEqual(await spark.sql('SELECT SUM(id), COUNT(*) FILTER (WHERE id < 999999998) ' +
    'FROM `ordered``ids` WHERE id >= 999999990').collect(), [[9999999945n, 8n]]);
});

test('derived ranges preserve filters, ordering, empty aggregates and overflow checks', async t => {
  const spark = new SparkSession();
  t.after(() => spark.stop());
  for (const partitions of [undefined, 3]) {
    const ids = spark.range(16, -12, -3, partitions);
    const filtered = ids.where('id > -5 AND id <= 10');
    assert.equal(await filtered.count(), 5n);
    assert.equal(await ids.filter('id IS NULL').count(), 0n);
    assert.equal(await ids.filter('id IS NOT NULL').count(), 10n);
    assert.deepEqual(await ids.where('id > -5').where('id <= 10').groupBy().sum('id').collect(), [[20n]]);
    const fetched = ids.filter('id >= 0 FETCH FIRST 2 ROWS ONLY');
    assert.equal(await fetched.count(), 2n);
    assert.deepEqual(await fetched.agg('sum(id)').collect(), [[29n]]);
    assert.deepEqual(await ids.orderBy('id DESC FETCH FIRST 2 ROWS ONLY').limit(1).collect(), [[16n]]);
    assert.deepEqual(await filtered.agg('sum(id)', 'avg(id)', 'count(*) filter (where id > 4)').collect(),
      [[20n, 4, 2n]]);
    assert.deepEqual(await ids.filter('id = 5').agg('count(*)', 'sum(id)', 'avg(id)').collect(),
      [[0n, null, null]]);
    assert.equal(await ids.where('id != 10 AND id > 0').count(), 5n);
    assert.deepEqual(await ids.orderBy('id ASC').limit(2).limit(4).collect(), [[-11n], [-8n]]);
    assert.deepEqual(await ids.limit(3).orderBy('id ASC').limit(2).collect(), [[10n], [13n]]);
    assert.deepEqual(await ids.orderBy('id DESC;').limit(1).collect(), [[16n]]);
    assert.equal(await ids.where('id > 0 LIMIT 1').count(), 1n);
    const max = (1n << 63n) - 1n;
    const overflow = spark.range(max, max - 3n, -1n, partitions);
    await assert.rejects(overflow.filter('id > 0').agg('sum(id)').collect(), /overflow|range/i);
  }
});
