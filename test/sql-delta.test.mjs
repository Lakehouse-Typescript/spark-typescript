import assert from 'node:assert/strict';
import { cp, mkdtemp, rm, utimes } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import test from 'node:test';
import { createTable, openTable, s } from 'delta-typescript';
import { SparkSession } from 'spark-typescript/sql';

async function fixture(t) {
  const spark = new SparkSession();
  const root = await mkdtemp(join(tmpdir(), 'spark-delta-'));
  t.after(async () => {
    await spark.stop();
    await rm(root, { recursive: true, force: true });
  });
  return { spark, path: join(root, 'orders') };
}

test('Delta loads lazily and keeps historical rows after appends and deletes', async t => {
  const { spark, path } = await fixture(t);
  const orders = spark.read.format('delta').load(path);
  const current = orders.filter("region = 'EU'").select('id').orderBy('id');
  const empty = await createTable(path, s.struct({id: s.long(), region: s.string()}), {partitionBy: ['region']});
  assert.deepEqual(await orders.columns(), ['id', 'region']);
  assert.deepEqual(await current.collect(), []);
  const initial = await empty.append([{id: 1n, region: 'EU'}, {id: 2n, region: 'APAC'}]);
  const pinned = spark.read.delta(pathToFileURL(path), {versionAsOf: initial.version});
  assert.deepEqual(await current.collect(), [[1n]]);
  const latest = await initial.append([{id: 3n, region: 'EU'}]);
  await latest.delete({where: 'id = 1'});
  assert.deepEqual(await current.collect(), [[3n]]);
  assert.deepEqual(await pinned.orderBy('id').collect(), [[1n, 'EU'], [2n, 'APAC']]);
  assert.deepEqual(await orders.groupBy('region').sum('id').orderBy('region').collect(),
    [['APAC', 2n], ['EU', 3n]]);
  await spark.registerDataFrameAsTable(pinned, 'original');
  assert.deepEqual(await spark.sql('SELECT COUNT(*) FROM original').collect(), [[2n]]);
});

test('registered Delta frames read live columns by name after a drop', async t => {
  const {spark, path} = await fixture(t);
  const initial = await createTable(path, s.struct({
    id: s.integer(), legacy: s.integer(), net: s.integer(), tax: s.integer(),
  }), {columnMapping: 'name', rows: [{id: 1, legacy: 40, net: 100, tax: 12}]});
  await spark.registerDataFrameAsTable(spark.read.delta(path), 'orders');
  await spark.registerDataFrameAsTable(spark.read.delta(path, {versionAsOf: initial.version}), 'pinned');
  const total = spark.sql('SELECT SUM(net) FROM orders');
  assert.deepEqual(await total.collect(), [[100n]]);

  const changed = await initial.dropColumn('legacy');
  assert.deepEqual(await total.collect(), [[100n]]);
  await changed.append([{id: 2, net: 50, tax: 6}]);
  assert.deepEqual(await total.collect(), [[150n]]);
  assert.deepEqual(await spark.sql('SELECT tax, net FROM orders ORDER BY id').collect(), [[12, 100], [6, 50]]);
  assert.deepEqual(await spark.sql('SELECT COUNT(*) FROM orders').collect(), [[2n]]);
  assert.deepEqual(await spark.sql('SELECT legacy, net FROM pinned').collect(), [[40, 100]]);
  await assert.rejects(spark.sql('SELECT legacy FROM orders').collect(), /Unknown DataFrame column legacy/);
});

test('registered Delta frames reject incompatible columns even without rows', async t => {
  const {spark, path} = await fixture(t);
  const initial = await createTable(path, s.struct({
    amount: s.decimal(12, 2), replacement: s.decimal(12, 3),
  }), {columnMapping: 'name'});
  await spark.registerDataFrameAsTable(spark.read.delta(path), 'orders');
  await (await initial.dropColumn('amount')).renameColumn('replacement', 'amount');
  await assert.rejects(spark.sql('SELECT amount FROM orders').collect(), /Incompatible DataFrame column amount/);
});

test('Delta batches preserve large integers, decimals and nulls', async t => {
  const { spark, path } = await fixture(t);
  const table = await createTable(path, s.struct({id: s.long(), amount: s.decimal(22, 2).nullable()}));
  const start = 9007199254740993n;
  await table.append(Array.from({length: 9}, (_, i) => ({
    id: start + BigInt(i), amount: i % 2 ? null : '12345678901234567890.12',
  })));
  const frame = spark.read.delta(path, {batchSize: 3});
  const rows = [];
  for await (const batch of frame.toColumnBatches({batchSize: 2})) {
    assert.ok(batch.rowCount <= 2);
    for (let i = 0; i < batch.rowCount; i++) rows.push(batch.vectors.map(v => v.get(i)));
  }
  assert.equal(rows.length, 9);
  assert.deepEqual(rows[0], [start, {kind:'decimal', coefficient:1234567890123456789012n, scale:2}]);
  assert.deepEqual(rows[1], [start + 1n, null]);
  assert.equal(rows[8][0], start + 8n);
});

test('Delta validates selectors and honors cancellation before file access', async t => {
  const { spark, path } = await fixture(t);
  assert.throws(() => spark.read.delta(' '), /empty/);
  assert.throws(() => spark.read.delta(path, {versionAsOf: 0, timestampAsOf: 1}), /Choose/);
  assert.throws(() => spark.read.delta(path, {versionAsOf: -1n}), /non-negative/);
  assert.throws(() => spark.read.delta(path, {batchSize: 0}), /positive/);
  await assert.rejects(spark.read.delta(path).toLocalIterator(AbortSignal.abort()).next(), {name: 'AbortError'});
});

test('Delta timestamp selection uses the requested commit time across later actions', async t => {
  const { spark, path } = await fixture(t);
  const empty = await createTable(path, s.struct({id: s.integer()}));
  const first = await empty.append([{id: 1}]);
  await first.append([{id: 2}]);
  const epoch = Date.UTC(2023, 0, 1);
  for (const version of [0, 1, 2]) {
    const time = new Date(epoch + version * 10000);
    await utimes(join(path, '_delta_log', String(version).padStart(20, '0') + '.json'), time, time);
  }
  const when = new Date(epoch + 15000);
  const historical = spark.read.delta(path, {timestampAsOf: when});
  when.setTime(epoch);
  assert.deepEqual(await historical.collect(), [[1]]);
  assert.equal(await spark.read.delta(path).count(), 2n);
});

test('Delta workers pin snapshots, preserve deletion vectors and reject divergent replicas', async t => {
  const {SparkConf, SparkContext, SparkWorkerServer} = await import('spark-typescript');
  const {randomUUID} = await import('node:crypto');
  const {spark: local, path} = await fixture(t);
  assert.throws(() => local.read.delta(path, {workerTable: 'orders'}), /remote Spark context/);
  const initial = await createTable(path, s.struct({id: s.long(), region: s.string()}), {
    deletionVectors: true, partitionBy: ['region'],
    rows: [{id: 1n, region: 'EU'}, {id: 2n, region: 'EU'}, {id: 3n, region: 'US'}],
  });
  const divergent = path + '-divergent';
  await cp(path, divergent, {recursive: true});
  await (await openTable(divergent)).delete({where: 'id = 2'});
  const latest = await initial.delete({where: 'id = 1'});
  assert.ok(latest.files().some(file => file.deletionVector));
  const root = path + '-worker';
  await cp(path, root, {recursive: true});
  await (await openTable(root)).append([{id: 4n, region: 'EU'}]);
  for (const file of initial.files()) await rm(join(path, decodeURIComponent(file.path)));
  const workers = [];
  const authToken = randomUUID();
  let sc;
  t.after(async () => {
    await sc?.stop();
    await Promise.all(workers.map(worker => worker.close()));
  });
  for (let i = 0; i < 2; i++) {
    workers.push(await SparkWorkerServer.start({authToken, deltaTables: {orders: root, divergent}}));
  }
  sc = new SparkContext(new SparkConf().setMaster('remote').set('spark.default.parallelism', '2')
    .setExecutors(workers.map(worker => worker.url), authToken));
  const spark = new SparkSession(sc);
  const options = {workerTable: 'orders', batchSize: 1};
  const frame = spark.read.delta(path, options);
  assert.deepEqual(await frame.orderBy('id').collect(), [[2n, 'EU'], [3n, 'US']]);
  assert.deepEqual(await frame.filter("region = 'EU' AND id >= 2").select('id').collect(), [[2n]]);
  assert.equal(await frame.count(), 2n);
  assert.deepEqual(await spark.read.delta(path, {...options, versionAsOf: initial.version})
    .select('id').orderBy('id').collect(), [[1n], [2n], [3n]]);
  await assert.rejects(spark.read.delta(path, {workerTable: 'divergent'}).collect(), /differ from driver snapshot/);
  await assert.rejects(spark.read.delta(path, {workerTable: 'missing'}).collect(), /Unknown worker Delta table/);
});

for (const [format, stats, properties] of [
  ['classic', 'JSON'],
  ['v2', 'JSON'],
  ['classic', 'JSON and structured', {'delta.checkpoint.writeStatsAsStruct': 'true'}],
  ['v2', 'structured only', {'delta.checkpoint.writeStatsAsStruct': 'true', 'delta.checkpoint.writeStatsAsJson': 'false'}],
]) {
  test(`Delta workers accept a ${format} checkpoint with ${stats} statistics`, async t => {
    const {SparkConf, SparkContext, SparkWorkerServer} = await import('spark-typescript');
    const {randomUUID} = await import('node:crypto');
    const {path} = await fixture(t);
    const initial = await createTable(path, s.struct({id: s.integer(), region: s.string()}), {
      deletionVectors: true, partitionBy: ['region'], checkpointPolicy: format,
      rows: [{id: 1, region: 'EU'}, {id: 2, region: 'EU'}, {id: 3, region: 'US'}],
    });
    const deleted = await initial.delete({where: 'id = 1'});
    const latest = properties ? await deleted.setProperties(properties) : deleted;
    const replica = path + '-worker';
    await cp(path, replica, {recursive: true});
    const authToken = randomUUID();
    const worker = await SparkWorkerServer.start({authToken, deltaTables: {orders: replica}});
    const spark = new SparkSession(new SparkContext(new SparkConf().setMaster('remote')
      .setExecutors([worker.url], authToken)));
    t.after(async () => { await spark.stop(); await worker.close(); });

    const frame = spark.read.delta(path, {workerTable: 'orders'}).orderBy('id');
    assert.deepEqual(await frame.collect(), [[2, 'EU'], [3, 'US']]);
    await latest.checkpoint(format === 'v2' ? {format, sidecarMaxRows: 1} : {format});
    assert.deepEqual(await frame.collect(), [[2, 'EU'], [3, 'US']]);
  });
}
