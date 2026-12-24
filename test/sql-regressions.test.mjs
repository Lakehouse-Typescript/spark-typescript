import assert from 'node:assert/strict';
import { once } from 'node:events';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

import { SparkConf, SparkContext } from '../dist/index.js';
import { SparkSession } from '../dist/sql.js';

function start(t, master = 'local[4]') {
  const session = new SparkSession(new SparkContext(new SparkConf().setMaster(master)));
  t.after(() => session.stop());
  return session;
}

const idColumn = [{ name: 'id', type: 'integer' }];

test('show prints SQL values like Spark', async (t) => {
  const session = start(t);
  const output = await session.sql(`SELECT 1.50 AS amount, timestamp'2024-01-02 03:04:05' AS at,
    date'2024-01-02' AS day, array(1, 2) AS list, map('a', 1) AS pairs,
    named_struct('x', 1, 'y', 'b') AS point`).show(20, { truncate: false });
  assert.match(output,
    /\| 1\.50 +\| 2024-01-02 03:04:05 +\| 2024-01-02 +\| \[1, 2\] +\| \{a -> 1\} +\| \{1, b\} +\|/);
  const rows = session.sparkContext.parallelize([[
    { kind: 'binary', bytes: Uint8Array.of(1, 255) },
    { kind: 'time', microseconds: 3_723_050_000n },
    { kind: 'time', microseconds: 60_000_000n },
  ]], 1);
  const values = session.createDataFrame(rows,
    [{ name: 'b', type: 'binary' }, { name: 't', type: 'time' }, { name: 'u', type: 'time' }]);
  assert.match(await values.show(), /\| \[01 FF\] \| 01:02:03\.05 \| 00:01:00 \|/);
});

test('bigint columns hold bigint values only', async (t) => {
  const session = start(t);
  session.createDataFrame(session.sparkContext.parallelize([[1], [1n], [null]], 1),
    [{ name: 'a', type: 'bigint' }], 'mixed');
  assert.deepEqual(await session.sql('SELECT a FROM mixed').collect(), [[1n], [1n], [null]]);
  assert.deepEqual(await session.sql('SELECT count(DISTINCT a) FROM mixed').collect(), [[1n]]);
});

test('DataFrame scans read partitions ahead and keep their order', async (t) => {
  const session = start(t);
  let running = 0;
  let highest = 0;
  let computed = 0;
  const rows = session.sparkContext.parallelize(Array.from({ length: 24 }, (_, id) => [id]), 12)
    .mapPartitions(async function* (values) {
      running += 1;
      computed += 1;
      highest = Math.max(highest, running);
      await delay(10);
      yield* values;
      running -= 1;
    });
  const frame = session.createDataFrame(rows, idColumn);
  assert.deepEqual((await frame.collect()).map(([id]) => id), Array.from({ length: 24 }, (_, id) => id));
  assert.ok(highest > 1 && highest <= 4, `ran ${highest} partitions at once`);
  computed = 0;
  assert.deepEqual(await frame.limit(1).collect(), [[0]]);
  assert.ok(computed < 12, `computed ${computed} partitions for one row`);
  const failing = session.createDataFrame(rows.map(([id]) => {
    if (id === 5) throw new Error('bad row');
    return [id];
  }), idColumn);
  await assert.rejects(failing.collect(), /bad row/);
});

test('tables can be replaced and dropped', async (t) => {
  const session = start(t);
  const { sparkContext } = session;
  const create = (values, options) => session.createDataFrame(
    sparkContext.parallelize(values.map((value) => [value]), 1), idColumn, 'items', options);
  const first = create([1]);
  assert.throws(() => create([2]), /already registered/);
  const earlier = session.sql('SELECT id FROM ITEMS');
  create([2, 3], { replace: true });
  assert.deepEqual(await session.sql('SELECT id FROM items').collect(), [[2], [3]]);
  assert.deepEqual(await first.collect(), [[1]]);
  assert.deepEqual(await earlier.collect(), [[1]]);

  const filtered = session.sql('SELECT id FROM items').filter('id > 2');
  await session.registerDataFrameAsTable(filtered, 'items', { replace: true });
  assert.deepEqual(await session.sql('SELECT id FROM items').collect(), [[3]]);
  assert.equal(session.dropTable('Items'), true);
  assert.equal(session.dropTable('items'), false);
  await assert.rejects(session.sql('SELECT id FROM items').collect());
  assert.deepEqual(await filtered.collect(), [[3]]);
  create([4]);
  assert.deepEqual(await session.sql('SELECT id FROM items').collect(), [[4]]);
});

test('queries may end with comments and semicolons', async (t) => {
  const session = start(t);
  for (const query of [
    'SELECT 1 AS a -- note', 'SELECT 1 AS a;', 'SELECT 1 AS a ; -- note\n', 'SELECT 1 AS a; /* x; */ ',
  ]) {
    assert.deepEqual(await session.sql(query).limit(1).collect(), [[1]], query);
    assert.deepEqual(await session.sql(query).groupBy('a').agg('count(*)').collect(), [[1, 1n]], query);
  }
  assert.deepEqual(await session.sql("SELECT ';' AS a, '--' AS b").filter("a = ';'").collect(), [[';', '--']]);
});

test('settings without an effect cause a warning', async (t) => {
  const warning = once(process, 'warning');
  const session = SparkSession.builder().master('local[1]')
    .config('spark.sql.shuffle.partitions', 8).getOrCreate();
  t.after(() => session.stop());
  assert.match((await warning)[0].message, /no effect.*spark\.sql\.shuffle\.partitions/);
});

test('older DataFrames see tables that are registered after another was replaced', async (t) => {
  const session = start(t);
  const table = (ids, name, options) => session.createDataFrame(
    session.sparkContext.parallelize(ids.map((id) => [id]), 1), idColumn, name, options);
  const base = table([1, 2, 3], 'base');
  table([0], 'unrelated');
  table([0], 'unrelated', { replace: true });
  table([1], 'keys');
  const matching = base.filter('id IN (SELECT id FROM keys)');
  assert.deepEqual(await matching.collect(), [[1]]);
  session.dropTable('keys');
  table([2], 'keys');
  assert.deepEqual(await matching.collect(), [[1]], 'a dropped table stays with its readers');
  assert.deepEqual(await session.sql('SELECT * FROM keys').collect(), [[2]]);
});

test('changing a collected DataFrame row does not change a cached RDD', async (t) => {
  const session = start(t);
  const rows = session.sparkContext
    .parallelize([[{ kind: 'binary', bytes: Uint8Array.of(1, 2) }]], 1).cache();
  const values = session.createDataFrame(rows, [{ name: 'content', type: 'binary' }]);
  (await values.collect())[0][0].bytes[0] = 9;
  assert.deepEqual([...(await values.collect())[0][0].bytes], [1, 2]);
});

test('rows that do not match a schema are explained without their text', async (t) => {
  const session = start(t);
  const columns = [{ name: 'id', type: 'integer', nullable: false }, { name: 'at', type: 'date' }];
  const read = (row) => session.createDataFrame(session.sparkContext.parallelize([row], 1), columns).collect();
  await assert.rejects(read([1.5, null]), /column id \(integer, not null\) received number 1\.5/);
  await assert.rejects(read([null, null]), /column id \(integer, not null\) received null/);
  await assert.rejects(read([1, new Date(0)]), /column at \(date\) received Date/);
  await assert.rejects(read([1, Object.create(null)]), /column at \(date\) received object/);
  await assert.rejects(read(['secret', null]), (error) =>
    /received string$/.test(error.message) && !error.message.includes('secret'));
  await assert.rejects(read([1]), /expected 2 values, received 1/);
  await assert.rejects(read({ id: 1 }), /rows must be arrays/);
});
