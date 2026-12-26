import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { SparkSession } from 'spark-typescript/sql';

// Supply the path of a built Delta checkout to check a provider before release.
const entry = (file, specifier) => process.argv[2]
  ? pathToFileURL(resolve(process.argv[2], 'dist', file)).href : specifier;
const { createTable, openTable, s } = await import(entry('index.js', 'delta-typescript'));
const { writableDeltaSource } = await import(entry('sql.js', 'delta-typescript/sql'));
const spark = new SparkSession();
const path = await mkdtemp(join(tmpdir(), 'delta-sql-'));
try {
  const table = await createTable(path, s.struct({id: s.integer(), amount: s.integer()}), {
    changeDataFeed: true, rowTracking: true,
  });
  spark.registerTable('orders', writableDeltaSource(table));
  const execute = sql => spark.sqlSession.execute(sql);
  await execute('INSERT INTO orders SELECT 1, 10 UNION ALL SELECT 2, 20');
  await spark.sql('SELECT 30 AS amount, 3 AS id').writeTo('orders').append();
  assert.equal(await spark.table('orders').count(), 3n);
  await execute('UPDATE orders SET amount = amount + 1 WHERE id = 2');
  await execute('DELETE FROM orders WHERE id = 3');
  await execute(`MERGE INTO orders t USING (SELECT 1 AS id, 40 AS amount UNION ALL SELECT 4, 25) s
    ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *`);
  await assert.rejects(execute(`MERGE INTO orders t USING (SELECT 1 AS id, 40 AS amount UNION ALL SELECT 1, 25) s
    ON t.id = s.id WHEN MATCHED THEN UPDATE SET *`), /multiple source/);
  assert.deepEqual(await spark.table('orders').orderBy('id').collect(), [[1, 40], [2, 21], [4, 25]]);
  assert.deepEqual(await spark.sql('SELECT * FROM orders VERSION AS OF 1 ORDER BY id').collect(), [[1, 10], [2, 20]]);
  await execute('INSERT OVERWRITE orders SELECT 5, 52');
  assert.deepEqual(await (await openTable(path)).read(), [{id: 5, amount: 52}]);
} finally {
  await spark.stop();
  await rm(path, {recursive: true, force: true});
}
