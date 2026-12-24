import assert from 'node:assert/strict';
import { cp, mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import test from 'node:test';
import { DateDay, Decimal, makeData, makeVector, TimeMicrosecond, TimestampNanosecond, Field, FixedSizeList, Float32, Int32, Int64, Schema, Table, Utf8, vectorFromArray } from 'apache-arrow';
import { appendLanceDataset, createLanceDataset, createLanceTag, deleteLanceRows } from 'lance-typescript';
import { NodeLanceStorage } from 'lance-typescript/node';
import { SparkSession } from 'spark-typescript/sql';

async function fixture(t) {
  const spark = new SparkSession();
  const root = await mkdtemp(join(tmpdir(), 'spark-lance-'));
  t.after(async () => {
    await spark.stop();
    await rm(root, { recursive: true, force: true });
  });
  const path = join(root, 'items.lance');
  return {spark, path, storage: new NodeLanceStorage(path)};
}

function data(ids) {
  const embedding = new FixedSizeList(3, new Field('item', new Float32(), false));
  return new Table(new Schema([
    new Field('id', new Int32(), false),
    new Field('name', new Utf8(), true),
    new Field('embedding', embedding, true),
    new Field('wide', new Int64(), false),
  ]), {
    id: vectorFromArray(ids, new Int32()),
    name: vectorFromArray(ids.map(id => id % 2 ? 'odd' : null), new Utf8()),
    embedding: vectorFromArray(ids.map(id => id === 2 ? null : [id, 1.5, -2]), embedding),
    wide: vectorFromArray(ids.map(id => 9007199254740992n + BigInt(id)), new Int64()),
  });
}

test('Lance reads projected Arrow vectors, nullable embeddings and exact integers', async t => {
  const {spark, path, storage} = await fixture(t);
  const frame = spark.read.format('lance').load(path);
  await createLanceDataset(storage, data([1,2,3]));
  assert.deepEqual(await frame.columns(), ['id', 'name', 'embedding', 'wide']);
  assert.deepEqual(await frame.select('wide', 'embedding').limit(2).collect(), [
    [9007199254740993n, {kind: 'list', elements: [1,1.5,-2]}],
    [9007199254740994n, null],
  ]);
  assert.deepEqual(await frame.filter("id >= 2 AND name = 'odd'").select('id').collect(), [[3]]);
  assert.deepEqual(await frame.filter('wide > 9007199254740993').select('id').collect(), [[2], [3]]);
  assert.deepEqual(await frame.agg('COUNT(*) AS n').collect(), [[3n]]);
});

test('Lance latest, version and tag reads account for deletions and page boundaries', async t => {
  const {spark, path, storage} = await fixture(t);
  const first = await createLanceDataset(storage, data([1,2,3]));
  await createLanceTag(storage, 'initial', { version: first.version });
  const latest = spark.read.lance(path, {batchSize: 2});
  const pinned = spark.read.lance(pathToFileURL(path), {versionAsOf: first.version});
  const tagged = spark.read.lance(path, {tag: 'initial'});
  assert.equal(await latest.count(), 3n);
  await appendLanceDataset(storage, data([4,5]));
  assert.equal(await latest.count(), 5n);
  await deleteLanceRows(storage, [{fragmentId: first.manifest.fragments[0].id, rowOffsets: [1]}]);
  assert.equal(await latest.count(), 4n);
  for (const frame of [pinned, tagged]) assert.deepEqual(await frame.select('id').collect(), [[1],[2],[3]]);
  const ids = [];
  for await (const batch of latest.select('id').toColumnBatches({batchSize: 2})) {
    assert.ok(batch.rowCount <= 2);
    for (let i = 0; i < batch.rowCount; i++) ids.push(batch.vectors[0].get(i));
  }
  assert.deepEqual(ids, [1,3,4,5]);
});

test('Lance rejects conflicting options and cancels before opening a dataset', async t => {
  const {spark, path} = await fixture(t);
  assert.throws(() => spark.read.lance(path, {versionAsOf: 0}), /positive/);
  assert.throws(() => spark.read.lance(path, {batchSize: -1}), /positive/);
  assert.throws(() => spark.read.lance(path, {tag: 'v', branch: 'main'}), /tag/);
  await assert.rejects(spark.read.lance(path).toLocalIterator(AbortSignal.abort()).next(), {name:'AbortError'});
});

test('Lance preserves pre-epoch dates, nanoseconds and signed decimal coefficients', async t => {
  const {spark, storage, path} = await fixture(t);
  const fields = [
    ['day', new DateDay(), Int32Array.of(-1, 1)],
    ['stamp', new TimestampNanosecond('UTC'), BigInt64Array.of(-123n, 1577836800123456789n)],
    ['time', new TimeMicrosecond(), BigInt64Array.of(123n, 456n)],
    ['amount', new Decimal(2, 12, 128), Uint32Array.of(-123, -1, -1, -1, 123, 0, 0, 0)],
  ];
  const schema = new Schema(fields.map(([name, type]) => new Field(name, type, false)));
  const columns = Object.fromEntries(fields.map(([name, type, data]) =>
    [name, makeVector(makeData({type, data, length: 2}))]));
  await createLanceDataset(storage, new Table(schema, columns));
  const rows = await spark.read.lance(path, {batchSize: 1}).collect();
  assert.deepEqual(rows[0], [
    {kind:'date', day:-1}, {kind:'timestamp', epochNanoseconds:-123n, withTimeZone:true},
    {kind:'time', microseconds:123n}, {kind:'decimal', coefficient:-123n, scale:2},
  ]);
  assert.equal(rows[1][1].epochNanoseconds, 1577836800123456789n);
  assert.equal(rows[1][3].coefficient, 123n);
});

test('remote Lance reads pinned fragments from registered worker roots', async t => {
  const {SparkConf, SparkContext, SparkWorkerServer} = await import('spark-typescript');
  const {randomUUID} = await import('node:crypto');
  const {spark: local, path, storage} = await fixture(t);
  assert.throws(() => local.read.lance(path, {workerDataset: 'items'}), /remote Spark context/);
  const first = await createLanceDataset(storage, data([1, 2, 3]));
  await appendLanceDataset(storage, data([4, 5]));
  const divergent = path + '-divergent';
  await cp(path, divergent, {recursive: true});
  await deleteLanceRows(new NodeLanceStorage(divergent), [
    {fragmentId: first.manifest.fragments[0].id, rowOffsets: [0]},
  ]);
  await deleteLanceRows(storage, [{fragmentId: first.manifest.fragments[0].id, rowOffsets: [1]}]);
  const root = path + '-worker';
  await cp(path, root, {recursive: true});
  await appendLanceDataset(new NodeLanceStorage(root), data([6]));
  await rm(join(path, 'data'), {recursive: true});
  const authToken = randomUUID();
  const workers = [];
  let sc;
  t.after(async () => {
    await sc?.stop();
    await Promise.all(workers.map(worker => worker.close()));
  });
  for (let i = 0; i < 2; i++) {
    workers.push(await SparkWorkerServer.start({authToken, lanceDatasets: {items: root, divergent}}));
  }
  sc = new SparkContext(new SparkConf().setMaster('remote').set('spark.default.parallelism', '2')
    .setExecutors(workers.map(worker => worker.url), authToken));
  const spark = new SparkSession(sc);
  const options = {workerDataset: 'items', batchSize: 1};
  const frame = spark.read.lance(path, options);
  assert.deepEqual(await frame.select('id').collect(), [[1], [3], [4], [5]]);
  assert.deepEqual(await frame.filter('id >= 4').select('wide').collect(),
    [[9007199254740996n], [9007199254740997n]]);
  assert.deepEqual(await spark.read.lance(path, {...options, versionAsOf: first.version})
    .select('id').collect(), [[1], [2], [3]]);
  await assert.rejects(spark.read.lance(path, {workerDataset: 'divergent'}).collect(), /differs from driver snapshot/);
  await assert.rejects(spark.read.lance(path, {workerDataset: 'missing'}).collect(), /Unknown worker Lance dataset/);
});
