import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { SparkSession } from 'spark-typescript/sql';
import { createTable, openTable as openDelta, s } from 'delta-typescript';
import { openTable as openHudi } from 'hudi-typescript';

async function fixture(t) {
  const path = await mkdtemp(join(tmpdir(), 'frame-writer-'));
  const spark = new SparkSession();
  t.after(async () => { await spark.stop(); await rm(path, {recursive: true, force: true}); });
  return { spark, path };
}

for (const format of ['delta', 'iceberg', 'hudi', 'parquet']) {
  test(format + ' path modes, partitioned writes, lazy ignore and reordered append', async t => {
    const { spark, path } = await fixture(t);
    const frame = spark.range(10).select('id', "case id % 2 when 0 then 'a' else 'b' end as city");
    const writer = frame.write.format(format).partitionBy('city');
    if (format === 'hudi') writer.option('recordKey', 'id');
    await writer.save(path);
    const data = spark.read.format(format).load(path);
    assert.equal(await data.count(), 10n);
    await assert.rejects(writer.save(path), /already exists/);
    await spark.sql('select * from missing_input').write.format(format).mode('ignore').save(path);
    const extra = spark.range(10, 11).select("'a' as city", 'id');
    await extra.write.format(format).mode('append').save(path);
    assert.equal(await data.count(), 11n);
    await frame.limit(2).write.format(format).mode('overwrite').save(path);
    assert.deepEqual((await data.collect()).sort(), [[0n, 'a'], [1n, 'b']]);
    if (format === 'delta') assert.ok((await openDelta(path)).version >= 2n);
  });
}

test('Hudi event ordering, incremental reads, deletes and grouped Delta output', async t => {
  const {spark, path} = await fixture(t);
  const orders = join(path, 'orders');
  const revenue = join(path, 'revenue');
  const write = (ts, amount) => spark.range(12).select('id', ts + ' as ts', amount + ' as amount',
    "case id % 2 when 0 then 'Berlin' else '東京' end as city").write.format('hudi').mode('append')
    .options({recordKey: 'id', orderingFields: 'ts', tableType: 'MERGE_ON_READ'}).save(orders);
  await write(1, 10);
  const first = (await openHudi(orders)).instant;
  await write(3, 12);
  const last = (await openHudi(orders)).instant;
  await write(2, 11);
  await write(3, 12);
  const changes = spark.read.hudi(orders, {queryType: 'incremental', beginInstantTime: first, endInstantTime: last});
  assert.equal(await changes.filter('ts = 3').count(), 12n);
  assert.equal(await spark.read.hudi(orders, {queryType: 'read_optimized'}).count(), 12n);
  await spark.compactHudi(orders);
  assert.equal(await spark.read.hudi(orders, {queryType: 'read_optimized'}).filter('ts = 3').count(), 12n);
  const totals = spark.read.hudi(orders).filter('ts = 3').groupBy('city').sum('amount');
  const sink = totals.write.format('delta').mode('append').options({txnAppId: 'sales', txnVersion: 9007199254740993n});
  await sink.save(revenue);
  await sink.save(revenue);
  assert.deepEqual((await spark.read.delta(revenue).collect()).sort(), [['Berlin', 72n], ['東京', 72n]]);
  await spark.range(2).write.format('hudi').option('operation', 'delete').mode('append').save(orders);
  assert.equal(await spark.read.hudi(orders).count(), 10n);
});

test('rejects restricted writes, cancelled actions and incomplete transactions', async t => {
  const {spark, path} = await fixture(t);
  const restricted = new SparkSession(undefined, {access: 'restricted'});
  t.after(() => restricted.stop());
  await assert.rejects(restricted.range(1).write.format('delta').save(path), {sqlCode: 'ACCESS_DENIED'});
  await assert.rejects(spark.range(1).write.format('hudi').save(path, {signal: AbortSignal.abort()}), {name: 'AbortError'});
  await assert.rejects(spark.range(1).write.format('delta').option('txnVersion', 1).save(path), /txnAppId/);
});

test('Parquet rejects incompatible appends before publication and reads underscore partition columns', async t => {
  const {spark, path} = await fixture(t);
  await spark.range(3).select('id', "'east' as _region").write.partitionBy('_region').save(path);
  await assert.rejects(spark.range(5).write.mode('append').save(path), /Incompatible Parquet schema/);
  assert.equal(await spark.read.parquet(path).count(), 3n);
});

test('Parquet writes Spark partition paths for Unicode names, values and reserved characters', async t => {
  const {spark, path} = await fixture(t);
  const frame = spark.range(4).select('id',
    "case id when 0 then '東京' when 1 then 'São Paulo' when 2 then 'x/y=1%*?#' else 'Zürich' end as `région`");
  await frame.write.partitionBy('région').save(path);
  assert.deepEqual((await readdir(path)).sort(), [
    process.platform === 'win32' ? 'région=São%20Paulo' : 'région=São Paulo',
    'région=Zürich', 'région=x%2Fy%3D1%25%2A%3F%23', 'région=東京',
  ]);
  assert.deepEqual(await spark.read.parquet(path).orderBy('id').collect(), await frame.collect());
});

test('Parquet groups empty and null keys in the default partition and preserves physical values', async t => {
  const {spark, path} = await fixture(t);
  const frame = spark.range(3).select('id', "case id when 0 then '' when 1 then 'city' else null end as _region");
  await frame.write.partitionBy('_region').save(path);
  assert.deepEqual((await readdir(path)).sort(), ['_region=__HIVE_DEFAULT_PARTITION__', '_region=city']);
  assert.deepEqual(await spark.read.parquet(path).orderBy('id').collect(), [[0n, ''], [1n, 'city'], [2n, null]]);
});

test('overwritePartitions replaces only the incoming Iceberg partition', async t => {
  const {spark, path} = await fixture(t);
  await spark.range(4).select('id', "case id % 2 when 0 then 'a' else 'b' end as city")
    .write.format('iceberg').partitionBy('city').save(path);
  const {LocalTable} = await import('iceberg-typescript/table');
  spark.registerIcebergCatalog('wh', {loadTable: () => LocalTable.open(path)});
  await spark.range(4, 5).select("'a' as city", 'id').writeTo('wh.db.orders').overwritePartitions();
  assert.deepEqual(await spark.read.iceberg(path).orderBy('id').collect(), [[1n, 'b'], [3n, 'b'], [4n, 'a']]);
});

test('failed first writes leave the destination available for retry', async t => {
  const {spark, path} = await fixture(t);
  spark.registerTable('broken', {
    columns: [{name: 'id', type: 'integer'}],
    async *scan() {
      yield {rowCount: 1, vectors: [{get: () => 42}]};
      throw new Error('interrupted stream');
    },
  });
  for (const format of ['hudi', 'delta', 'parquet']) {
    const writer = spark.table('broken').write.format(format);
    if (format === 'hudi') writer.option('recordKey', 'id');
    await assert.rejects(writer.save(join(path, format)), /interrupted stream/);
    assert.deepEqual(await readdir(path), []);
  }
});

test('path writers preserve precise numeric, temporal, binary and nested values', async t => {
  const {spark, path} = await fixture(t);
  const source = join(path, 'source');
  const table = await createTable(source, s.struct({
    id: s.long(), flag: s.boolean(), ratio: s.float(), amount: s.decimal(28, 4),
    day: s.date(), time: s.timestamp(), local: s.timestampNtz(), bytes: s.binary(),
    context: s.struct({tags: s.array(s.string().nullable())}),
    labels: s.map(s.string(), s.long().nullable()), missing: s.string().nullable(),
  }));
  await table.append([{
    id: 9007199254740993n, flag: true, ratio: 1.5, amount: '12345678901234567890.1200',
    day: '1969-12-31', time: -1n, local: 123n, bytes: Uint8Array.of(0, 255),
    context: {tags: ['東京', null]}, labels: new Map([['one', 2n], ['two', null]]), missing: null,
  }]);
  const frame = spark.read.delta(source);
  const expected = await frame.collect();
  for (const format of ['delta', 'hudi', 'parquet', 'iceberg']) {
    const dest = join(path, format);
    const writer = frame.write.format(format);
    if (format === 'hudi') writer.option('recordKey', 'id');
    await writer.save(dest);
    assert.deepEqual(await spark.read.format(format).load(dest).collect(), expected, format);
  }
});
