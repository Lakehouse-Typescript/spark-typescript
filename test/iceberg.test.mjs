import assert from 'node:assert/strict';
import test from 'node:test';
import { SparkConf, SparkContext } from '../dist/index.js';

test('Iceberg RDD plans once per action and streams each file once', async t => {
  const sc = new SparkContext(new SparkConf({ master: 'local[2]' }));
  t.after(() => sc.stop());
  const options = { columns: ['id'], snapshotId: 42n, where: { op: 'eq', column: ['region'], value: 'EU' } };
  let plans = 0;
  const scanned = [];
  const rows = sc.read.iceberg({
    async planFiles(request) {
      assert.deepEqual(request, options);
      plans++;
      return [1, 2, 3];
    },
    async *scan({ signal, ...request }, files) {
      assert.ok(signal instanceof AbortSignal);
      assert.deepEqual(request, options);
      assert.ok(files.length > 0);
      scanned.push(...files);
      for (const id of files) yield { id };
    },
  }, options, 5);
  assert.equal(plans, 0);
  assert.deepEqual(await rows.map(row => row.id).collect(), [1, 2, 3]);
  assert.equal(plans, 1);
  assert.deepEqual(scanned.sort(), [1, 2, 3]);
  assert.deepEqual(await rows.take(1), [{ id: 1 }]);
  assert.equal(plans, 2);
});

test('Iceberg RDD closes an unbounded scan after take', async t => {
  const sc = new SparkContext(new SparkConf({ master: 'local[1]' }));
  t.after(() => sc.stop());
  let closed = false;
  const table = {
    async planFiles() { return [1]; },
    async *scan() {
      try {
        yield 1;
        assert.fail('read beyond take');
      } finally {
        closed = true;
      }
    },
  };
  assert.deepEqual(await sc.read.iceberg(table).take(1), [1]);
  assert.ok(closed);
  assert.throws(() => sc.read.iceberg(table, { limit: 1 }), /global limit/);
});

test('catalog reads share one table and file plan across partitions per action', async t => {
  const sc = new SparkContext(new SparkConf({master: 'local[3]'}));
  t.after(() => sc.stop());
  let loads = 0;
  let plans = 0;
  const catalog = {
    async loadTable(id, {signal}) {
      assert.deepEqual(id, {namespace: ['a.b', 'nested'], name: 'order`s'});
      signal.throwIfAborted();
      const version = ++loads;
      return {
        async planFiles(options) {
          assert.deepEqual(options, {columns: ['id'], snapshotId: 7n});
          plans++;
          return [1, 2, 3, 4];
        },
        async *scan(options, files) {
          assert.equal(options.snapshotId, 7n);
          for (const file of files) yield {id: version * 10 + file};
        },
      };
    },
  };
  const rows = sc.read.iceberg('wh.`a.b`.nested.`order``s`', {columns: ['id'], snapshotId: 7n}, 6);
  sc.registerIcebergCatalog('wh', catalog);
  assert.throws(() => sc.registerIcebergCatalog('wh', catalog), /already registered/);
  assert.equal(loads, 0);
  assert.deepEqual(await rows.map(row => row.id).collect(), [11, 12, 13, 14]);
  assert.deepEqual(await rows.map(row => row.id).collect(), [21, 22, 23, 24]);
  assert.equal(loads, 2);
  assert.equal(plans, 2);
});

test('catalog-managed scans run once even with multiple partitions', async t => {
  const sc = new SparkContext(new SparkConf({master: 'local[2]'}));
  t.after(() => sc.stop());
  let scans = 0;
  sc.registerIcebergCatalog('wh', {
    async loadTable() {
      return {async *scan({signal}) {
        signal.throwIfAborted();
        scans++;
        yield {region: 'APAC', amount: 2};
        yield {region: 'EU', amount: 9};
        yield {region: 'APAC', amount: 5};
      }};
    },
  });
  const totals = sc.read.iceberg('wh.orders', {}, 5)
    .filter(row => row.region === 'APAC')
    .mapToPair(row => [row.region, row.amount])
    .reduceByKey((a,b) => a + b);
  assert.deepEqual(await totals.collect(), [['APAC', 7]]);
  assert.equal(scans, 1);
  for (const invalid of ['wh', 'wh..t', 'wh.t.', 'wh.`open']) {
    await assert.rejects(sc.read.iceberg(invalid).collect(), /identifier|Expected catalog/);
  }
  await assert.rejects(sc.read.iceberg('missing.name').collect(), /Unknown Iceberg catalog/);
});
