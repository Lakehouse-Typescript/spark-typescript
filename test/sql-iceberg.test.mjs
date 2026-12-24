import assert from 'node:assert/strict';
import test from 'node:test';
import { writableIcebergSource } from 'spark-sql';
import { SparkSession } from 'spark-typescript/sql';

test('Iceberg frames scan lazily and append by name through the registered provider', async t => {
  const spark = new SparkSession();
  t.after(() => spark.stop());
  const scans = [];
  const schema = { fields: [{ name: 'id', type: 'long' }, { name: 'label', type: 'string' }] };
  const source = {
    schema,
    async *scanColumns(request) {
      scans.push(request);
      yield { rowCount: 2, columns: { id: [1n, 2n], label: ['one', 'two'] } };
    },
  };
  const frame = spark.read.iceberg(source).filter('id > 1').select('label', 'id');
  assert.equal(scans.length, 0);
  const written = [];
  const destination = {
    ...source,
    async append(rows) {
      for await (const row of rows) written.push(row);
      return destination;
    },
  };
  spark.registerTable('copy`one', writableIcebergSource(destination));
  await frame.writeTo('copy`one').append();
  assert.deepEqual(written, [{ id: 2n, label: 'two' }]);
  assert.equal(scans.length, 1);
  assert.deepEqual(await spark.table('copy`one').select('id').collect(), [[1n], [2n]]);
  await assert.rejects(frame.writeTo('missing').append(), /Unknown destination/);
});

test('a restricted session preserves its write restrictions', async t => {
  const spark = new SparkSession(undefined, { access: 'restricted' });
  t.after(() => spark.stop());
  const table = {
    schema: { fields: [{ name: 'id', type: 'long' }] },
    async *scanColumns() { yield { rowCount: 1, columns: { id: [1n] } }; },
    async append() { assert.fail('unexpected write'); },
  };
  spark.registerTable('target', writableIcebergSource(table));
  await assert.rejects(spark.read.iceberg(table).writeTo('target').append(), { sqlCode: 'ACCESS_DENIED' });
});

test('named Iceberg frames resolve lazily, forward snapshots and reload on each action', async t => {
  const spark = new SparkSession();
  t.after(() => spark.stop());
  let loads = 0;
  spark.sparkContext.registerIcebergCatalog('wh', {
    async loadTable(id, {signal}) {
      assert.deepEqual(id, {namespace: ['sales'], name: 'orders'});
      signal.throwIfAborted();
      const current = BigInt(++loads);
      return {
        schema: {fields: [{name: 'id', type: 'long'}]},
        async *scanColumns(request) {
          assert.equal(request.snapshotId, 42n);
          yield {rowCount: 1, columns: {id: [current]}};
        },
      };
    },
  });
  const frame = spark.read.iceberg('wh.sales.orders', {snapshotId: 42n}).select('id');
  assert.equal(loads, 0);
  assert.deepEqual(await frame.collect(), [[1n]]);
  assert.deepEqual(await frame.collect(), [[2n]]);
  const abort = AbortSignal.abort();
  await assert.rejects(frame.toLocalIterator(abort).next(), {name: 'AbortError'});
  assert.equal(loads, 2);
});

test('format load and grouped sum quote identifiers and retain lazy catalog semantics', async t => {
  const spark = new SparkSession();
  t.after(() => spark.stop());
  const fields = [{name: 'country', type: 'string'}, {name: 'net amount', type: 'long'}];
  let loads = 0;
  spark.registerIcebergCatalog('wh', {
    async loadTable() {
      loads++;
      return {
        schema: {fields},
        async *scanColumns() {
          yield {rowCount: 4, columns: {country: ['JP', 'DE', 'JP', 'DE'], 'net amount': [4n, 7n, 2n, null]}};
        },
      };
    },
  });
  const orders = spark.read.format('ICEBERG').load('wh.sales.orders');
  const totals = orders.groupBy('country').sum('net amount').orderBy('country');
  assert.equal(loads, 0);
  assert.deepEqual(await totals.collect(), [['DE', 7n], ['JP', 6n]]);
  assert.deepEqual(await totals.columns(), ['country', 'sum(net amount)']);
  assert.throws(() => orders.groupBy().sum(), /requires at least one/);
  assert.throws(() => spark.read.format('unknown'), /Unsupported DataFrame format/);
});

test('qualified append resolves each side once and streams into one destination commit', async t => {
  const spark = new SparkSession();
  t.after(() => spark.stop());
  const schema = {fields: [{name: 'id', type: 'long'}, {name: 'region', type: 'string'}]};
  const loads = [];
  const writes = [];
  let attempts = 0;
  const source = {
    schema,
    async *scanColumns() {
      yield {rowCount: 2, columns: {id: [1n, 2n], region: ['JP', 'DE']}};
    },
  };
  const target = {
    schema,
    async *scanColumns() { assert.fail('destination scanned'); },
    async append(rows) {
      attempts++;
      for await (const row of rows) writes.push(row);
      return target;
    },
  };
  spark.registerIcebergCatalog('wh', {
    async loadTable({name, namespace}) {
      assert.deepEqual(namespace, ['sales']);
      loads.push(name);
      return name === 'out' ? target : source;
    },
  });
  const frame = spark.read.format('iceberg').load('wh.sales.orders').select('region', 'id');
  await frame.writeTo('wh.sales.out').append();
  assert.deepEqual(loads.sort(), ['orders', 'out']);
  assert.equal(attempts, 1);
  assert.deepEqual(writes, [{id: 1n, region: 'JP'}, {id: 2n, region: 'DE'}]);
  await assert.rejects(frame.writeTo('wh.sales.readonly').append(), /writable table/);
});

test('restricted sessions reject named appends before loading either catalog table', async t => {
  const spark = new SparkSession(undefined, {access: 'restricted'});
  t.after(() => spark.stop());
  spark.registerIcebergCatalog('wh', {async loadTable() { assert.fail('unexpected table load'); }});
  await assert.rejects(spark.read.iceberg('wh.src').writeTo('wh.dest').append(), {sqlCode: 'ACCESS_DENIED'});
});

test('an ambiguous catalog commit is reported without replaying the append', async t => {
  const spark = new SparkSession();
  t.after(() => spark.stop());
  const written = [];
  let attempts = 0;
  spark.registerIcebergCatalog('wh', {
    async loadTable() {
      return {
        schema: {fields: [{name: 'id', type: 'long'}]},
        async *scanColumns() { assert.fail('unexpected destination scan'); },
        async append(rows) {
          attempts++;
          for await (const row of rows) written.push(row.id);
          throw new Error('commit response lost');
        },
      };
    },
  });
  await assert.rejects(spark.range(3).writeTo('wh.sales.out').append(), /commit response lost/);
  assert.equal(attempts, 1);
  assert.deepEqual(written, [0n, 1n, 2n]);
});
