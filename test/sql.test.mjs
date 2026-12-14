import assert from 'node:assert/strict';
import test from 'node:test';

import { SparkSession } from '../dist/sql.js';

test('SparkSession runs SQL over RDD-backed DataFrames', async () => {
  const spark = SparkSession.builder()
    .appName('sql-integration')
    .master('local[2]')
    .getOrCreate();
  try {
    const people = spark.createDataFrame(
      spark.sparkContext.parallelize([
        [1, 'Ada'],
        [2, 'Ada'],
        [3, 'Grace'],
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
    assert.deepEqual(result, [['Ada', 2n], ['Grace', 1n]]);

    const filtered = await people
      .filter('id >= 2')
      .select('name')
      .orderBy('name')
      .collect();
    assert.deepEqual(filtered, [['Ada'], ['Grace']]);
    assert.deepEqual(await people.columns(), ['id', 'name']);
    assert.equal(await people.count(), 3n);
    assert.match(await people.show(2), /Ada/);

    await spark.registerDataFrameAsTable(people.filter('id > 1'), 'adults');
    assert.deepEqual(
      await spark.sql('SELECT name FROM adults ORDER BY name').collect(),
      [['Ada'], ['Grace']],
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
    for (const row of [[1], [1, 'Ada', 'extra'], [1, undefined]]) {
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
