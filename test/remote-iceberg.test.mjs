import assert from 'node:assert/strict';
import test from 'node:test';
import { SparkConf, SparkContext, SparkWorkerServer } from 'spark-typescript';
import { SparkSession } from 'spark-typescript/sql';

async function setup(t, driver, worker) {
  const authToken = 'distributed-iceberg-tests-1234';
  const workers = await Promise.all([0, 1].map(index => SparkWorkerServer.start({
    authToken, icebergCatalogs: { wh: { loadTable: (id, options) => worker(index, id, options) } },
  })));
  const sc = new SparkContext(new SparkConf().setMaster('remote')
    .set('spark.default.parallelism', '4').set('spark.task.maxFailures', '2')
    .setExecutors(workers.map(w => w.url), authToken));
  sc.registerIcebergCatalog('wh', { loadTable: driver });
  t.after(async () => { await sc.stop(); await Promise.all(workers.map(w => w.close())); });
  return sc;
}

test('worker catalog scans pin one snapshot, retry a file and keep worker delete tasks', async t => {
  let plans = 0;
  let snapshot = 7n;
  const reads = [];
  const visits = new Set();
  const tasks = ['a','b','c','d'].map(path => ({file: {path}}));
  const loads = [];
  const sc = await setup(t, async () => ({
    currentSnapshot: () => ({'snapshot-id': snapshot++}),
    uuid: () => 'orders',
    async planFiles(options) { plans++; loads.push(options.snapshotId); return tasks; },
    scan() { assert.fail('driver scanned rows'); },
    scanColumns() { assert.fail('driver scanned columns'); },
    schema: { fields: [{ name: 'id', type: 'long' }] },
  }), async (index, id, {signal}) => {
    visits.add(index);
    assert.deepEqual(id, {namespace: ['db'], name: 'orders'});
    signal.throwIfAborted();
    return {
      uuid: () => 'orders',
      async planFiles() { return [...tasks].reverse().map(task => ({ ...task, deletes: [1] })); },
      async *scan(options, files) {
        assert.equal(files.length, 1);
        assert.deepEqual(files[0].deletes, [1]);
        assert.deepEqual(options.columns, ['id']);
        const path = files[0].file.path;
        const retry = path === 'b' && !reads.includes('b');
        reads.push(path);
        if (retry) throw new Error('transient storage failure');
        yield {id: options.snapshotId * 10n + BigInt(path.charCodeAt(0) - 97)};
      },
    };
  });
  const rows = sc.read.iceberg('wh.db.orders', {columns: ['id']});
  assert.equal(plans, 0);
  assert.deepEqual(await rows.map(sc.task(row => row.id)).collect(), [70n,71n,72n,73n]);
  assert.deepEqual(reads.sort(), ['a','b','b','c','d']);
  assert.equal(visits.size, 2);
  const spark = new SparkSession(sc);
  assert.deepEqual(await spark.read.iceberg('wh.db.orders').select('id').collect(), [[80n],[81n],[82n],[83n]]);
  assert.deepEqual(loads, [7n,8n]);
});

test('remote catalog-managed scans stop on take and release their stream', async t => {
  let closed = 0;
  const sc = await setup(t, async () => ({
    metadataLocation: 'metadata-1', scan() { assert.fail('driver read'); },
  }), async () => ({
    metadataLocation: 'metadata-1',
    async *scan() {
      try {
        yield {id: 1};
        assert.fail('read past first row');
      } finally { closed++; }
    },
  }));
  assert.deepEqual(await sc.read.iceberg('wh.orders').take(1), [{id: 1}]);
  assert.equal(closed, 1);
});

test('workers reject changed metadata and incomplete file plans', async t => {
  const sc = await setup(t, async () => ({
    metadataLocation: 'metadata-1', async planFiles() { return [{file: {path: 'a'}}]; },
    scan() { assert.fail('driver read'); },
  }), async () => ({
    metadataLocation: 'metadata-2', async planFiles() { return []; },
    scan() { assert.fail('mismatched scan'); },
  }));
  await assert.rejects(sc.read.iceberg('wh.orders', {}, 1).collect(), /version changed/);
  await assert.rejects(sc.read.iceberg('wh.orders', {snapshotId: 42n}, 1).collect(), /missing assigned files/);
});
