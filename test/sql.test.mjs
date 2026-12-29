import assert from 'node:assert/strict';
import test from 'node:test';
import { memorySource } from 'spark-sql';

import { SparkSession } from '../dist/sql.js';

test('registerTable queries a SQL provider in the session', async () => {
  const spark = SparkSession.builder().master('local[1]').getOrCreate();
  const provider = memorySource([{ name: 'id', type: 'integer' }], [[1], [2]]);
  try {
    assert.equal(spark.registerTable('items', provider), spark);
    assert.deepEqual(await spark.sql('SELECT id FROM items ORDER BY id').collect(), [[1], [2]]);
    assert.throws(() => spark.registerTable('items', provider), /already registered/);
  } finally {
    await spark.stop();
  }
  assert.throws(() => spark.registerTable('other', provider), /stopped/);
});

test('SQL options configure the session working-memory budget', async () => {
  const spark = SparkSession.builder()
    .sqlOptions({ limits: { maxWorkingMemoryBytes: 0 } })
    .getOrCreate();
  try {
    spark.registerTable('items', memorySource(
      [{ name: 'id', type: 'integer' }], [[1], [2]],
    ));
    await assert.rejects(
      spark.sql('SELECT DISTINCT id FROM items').collect(),
      (error) => error?.limitName === 'maxWorkingMemoryBytes',
    );
  } finally {
    await spark.stop();
  }
});

test('SparkSession runs SQL over RDD-backed DataFrames', async () => {
  const spark = SparkSession.builder()
    .appName('sql-integration')
    .master('local[2]')
    .getOrCreate();
  try {
    const people = spark.createDataFrame(
      spark.sparkContext.parallelize([
        [1, 'User01'],
        [2, 'User01'],
        [3, 'User14'],
      ], 2),
      [
        { name: 'id', type: 'integer' },
        { name: 'name', type: 'string' },
      ],
      'people',
    );

    const result = await spark.sql(
      'SELECT name, COUNT(*) AS total FROM people GROUP BY name ORDER BY name',
    ).collect();
    assert.deepEqual(result, [['User01', 2n], ['User14', 1n]]);

    const filtered = await people
      .filter('id >= 2')
      .select('name')
      .orderBy('name')
      .collect();
    assert.deepEqual(filtered, [['User01'], ['User14']]);
    assert.deepEqual(await people.columns(), ['id', 'name']);
    assert.equal(await people.count(), 3n);
    assert.match(await people.show(2), /User01/);
    assert.deepEqual(
      await people.groupBy('name').agg('COUNT(*) AS total').orderBy('name').collect(),
      [['User01', 2n], ['User14', 1n]],
    );
    assert.deepEqual(
      await people.groupBy().agg('COUNT(*) AS total', 'SUM(id) AS id_sum').collect(),
      [[3n, 6n]],
    );

    await spark.registerDataFrameAsTable(people.filter('id > 1'), 'adults');
    assert.deepEqual(
      await spark.sql('SELECT name FROM adults ORDER BY name').collect(),
      [['User01'], ['User14']],
    );
  } finally {
    await spark.stop();
  }
});

test('SparkSession builder reuses the active session and refreshes after stop', async () => {
  const first = SparkSession.builder().master('local[1]').getOrCreate();
  assert.equal(SparkSession.builder().getOrCreate(), first);
  await first.stop();
  const second = SparkSession.builder().master('local[1]').getOrCreate();
  assert.notEqual(second, first);
  const staleDataFrame = second.sql('SELECT 1 AS value');
  await second.stop();
  assert.throws(() => second.sql('SELECT 1'), /SparkContext has been stopped/);
  await assert.rejects(staleDataFrame.collect(), /SparkContext has been stopped/);
});

test('DataFrame validation reports malformed expressions', async () => {
  const spark = SparkSession.builder().master('local[1]').getOrCreate();
  try {
    const frame = spark.sql('SELECT 1 AS value');
    assert.throws(() => frame.select(), /select\(\) requires at least one expression/);
    assert.throws(() => frame.filter('  '), /filter\(\) expressions must not be empty/);
    assert.throws(() => frame.groupBy('  '), /groupBy\(\) expressions must not be empty/);
    assert.throws(() => frame.groupBy().agg(), /agg\(\) requires at least one expression/);
    assert.throws(() => frame.limit(-1), /limit\(\) requires a non-negative safe integer/);
  } finally {
    await spark.stop();
  }
});

test('createDataFrame validates each row against its schema', async () => {
  const spark = SparkSession.builder().master('local[1]').getOrCreate();
  try {
    const schema = [
      { name: 'id', type: 'integer' },
      { name: 'name', type: 'string' },
    ];
    for (const row of [[1], [1, 'User01', 'extra'], [1, undefined]]) {
      const dataFrame = spark.createDataFrame(
        spark.sparkContext.parallelize([row]),
        schema,
      );
      await assert.rejects(
        dataFrame.select('id').collect(),
        /row does not match its schema/,
      );
    }
  } finally {
    await spark.stop();
  }
});

test('show formats large results without exceeding argument limits', async () => {
  const spark = SparkSession.builder().master('local[2]').getOrCreate();
  try {
    const size = 135_000;
    const rows = spark.sparkContext.range(0, size, 1, 2).map((value) => [value]);
    const frame = spark.createDataFrame(rows, [{ name: 'value', type: 'integer' }]);
    const rendered = await frame.show(size);
    assert.equal(rendered.split('\n').length, size + 4);
    assert.match(rendered, /134999/);
  } finally {
    await spark.stop();
  }
});

test('DataFrames expose row and column streams and forward registered batches', async t => {
  const spark = new SparkSession();
  t.after(() => spark.stop());
  spark.registerTable('items', memorySource(
    [{ name: 'id', type: 'integer' }], [[1], [2], [3]],
  ));
  const frame = spark.sql('SELECT id FROM items');
  assert.deepEqual(await Array.fromAsync(frame.toLocalIterator()), [[1], [2], [3]]);
  const pages = await Array.fromAsync(frame.toColumnBatches({ batchSize: 2, copy: true }));
  assert.deepEqual(pages.map(page => page.rowCount), [2, 1]);
  assert.deepEqual(pages.map(page => page.vectors[0].get(0)), [1, 3]);
  await spark.registerDataFrameAsTable(frame, 'other');
  assert.deepEqual(await spark.sql('SELECT id FROM other').collect(), [[1], [2], [3]]);
  const signal = AbortSignal.abort(new Error('cancelled'));
  await assert.rejects(frame.toColumnBatches({ signal }).next(), /cancelled/);
});

test('create owns its context and tables and preserves the shared session', async () => {
  const builder = SparkSession.builder().appName('first').master('local[1]');
  const first = builder.create();
  assert.equal(SparkSession.getActiveSession(), undefined);
  const shared = SparkSession.builder().appName('shared').getOrCreate();
  const second = builder.appName('second').master('local[2]').create();
  try {
    assert.equal(SparkSession.builder().getOrCreate(), shared);
    assert.equal(first.sparkContext.appName, 'first');
    assert.equal(first.sparkContext.defaultParallelism, 1);
    assert.equal(second.sparkContext.appName, 'second');
    assert.equal(second.sparkContext.defaultParallelism, 2);
    const sessions = [first, second, shared];
    for (const [i, session] of sessions.entries()) {
      session.registerTable('items', memorySource([{ name: 'id', type: 'integer' }], [[i]]));
    }
    const read = (session) => session.sql('SELECT id FROM items').collect();
    assert.deepEqual(await Promise.all(sessions.map(read)), [[[0]], [[1]], [[2]]]);
    await first.stop();
    assert.deepEqual(await read(second), [[1]]);
    assert.equal(SparkSession.getActiveSession(), shared);
    await shared.stop();
    assert.equal(SparkSession.getActiveSession(), undefined);
    assert.deepEqual(await read(second), [[1]]);
  } finally {
    await Promise.all([first.stop(), second.stop(), shared.stop()]);
  }
});
