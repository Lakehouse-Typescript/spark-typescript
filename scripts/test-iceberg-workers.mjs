import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { SparkContext, SparkConf, SparkWorkerServer } from '../dist/index.js';
import { SparkSession } from '../dist/sql.js';

// Resolve the public exports of a built checkout or an installed dependency.
const local = createRequire(process.argv[2] ? resolve(process.argv[2], 'package.json') : import.meta.url);
const load = name => import(pathToFileURL(local.resolve(name)).href);
const { defineSchema, required, identity, partitionBy } = await load('iceberg-typescript');
const { LocalTable } = await load('iceberg-typescript/table');
const directory = await mkdtemp(join(tmpdir(), 'iceberg-worker-'));
const destination = await mkdtemp(join(tmpdir(), 'iceberg-append-'));
const authToken = randomUUID();
const visits = [0, 0];
const workers = [];
let sc;
try {
  let table = await LocalTable.create(directory, defineSchema([
    required('id', 'long'), required('region', 'string'),
  ]));
  for (let i = 0; i < 4; i++) {
    table = await table.append([
      { id: BigInt(i * 2), region: 'APAC' }, { id: BigInt(i * 2 + 1), region: 'EU' },
    ]);
  }
  const snapshotId = table.currentSnapshot()['snapshot-id'];
  for (const index of visits.keys()) {
    const catalog = {
      async loadTable(id) {
        assert.deepEqual(id, { namespace: ['sales'], name: 'orders' });
        visits[index]++;
        return LocalTable.open(directory);
      },
    };
    workers.push(await SparkWorkerServer.start({ authToken, icebergCatalogs: { wh: catalog } }));
  }
  sc = new SparkContext(new SparkConf().setMaster('remote').set('spark.default.parallelism', '4')
    .setExecutors(workers.map(worker => worker.url), authToken));
  const schema = defineSchema([required('id', 'long'), required('region', 'string')]);
  await LocalTable.create(destination, schema, { partitionSpec: partitionBy(schema, [identity('region')]) });
  sc.registerIcebergCatalog('wh', {
    async loadTable(id) { return id.name === 'orders_copy' ? LocalTable.open(destination) : table; },
  });
  const name = 'wh.sales.orders';
  const options = { columns: ['id'], where: { op: 'eq', column: ['region'], value: 'APAC' } };
  const ids = async settings => (await sc.read.iceberg(name, settings, 4)
    .map(sc.task(row => row.id)).collect()).sort((a, b) => Number(a - b));
  assert.deepEqual(await ids(options), [0n, 2n, 4n, 6n]);
  assert.ok(visits.every(n => n > 0));
  table = await table.deleteWhere({ op: 'eq', column: ['id'], value: 2n });
  assert.deepEqual(await ids(options), [0n, 4n, 6n]);
  assert.deepEqual(await ids({ ...options, snapshotId }), [0n, 2n, 4n, 6n]);
  const spark = new SparkSession(sc);
  const query = settings => spark.read.iceberg(name, settings)
    .filter("region = 'APAC'").select('id').orderBy('id').collect();
  assert.deepEqual(await query(), [[0n], [4n], [6n]]);
  assert.deepEqual(await query({ snapshotId }), [[0n], [2n], [4n], [6n]]);
  const orders = spark.read.format('iceberg').load(name);
  assert.deepEqual(await orders.groupBy('region').sum('id').orderBy('region').collect(),
    [['APAC', 10n], ['EU', 16n]]);
  await orders.select('region', 'id').writeTo('wh.sales.orders_copy').append();
  const copy = await LocalTable.open(destination);
  assert.equal(copy.metadata.snapshots.length, 1);
  const files = await copy.planFiles();
  assert.equal(files.length, 2);
  assert.deepEqual(files.map(task => task.file.partition.region).sort(), ['APAC', 'EU']);
  const copied = await Array.fromAsync(copy.scan());
  assert.deepEqual(copied.map(row => row.id).sort(), [0n, 1n, 3n, 4n, 5n, 6n, 7n]);
  console.log('Distributed Iceberg scans, aggregation and partitioned append passed');
} finally {
  await sc?.stop();
  await Promise.all(workers.map(worker => worker.close()));
  await rm(destination, { recursive: true, force: true });
  await rm(directory, { recursive: true, force: true });
}
