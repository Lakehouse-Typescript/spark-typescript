import assert from 'node:assert/strict';
import test from 'node:test';

import { collectAsync } from '../dist/execution.js';
import { DataFrame, SparkSession } from '../dist/sql.js';

test('RDD table providers validate scan projections', async (t) => {
  const session = new SparkSession();
  t.after(() => session.stop());
  const sql = session.sqlSession;
  const register = sql.register;
  let provider;
  sql.register = function (name, table) {
    provider = table;
    return register.call(this, name, table);
  };
  const columns = [{ name: 'id', type: 'integer' }];
  session.createDataFrame(session.sparkContext.parallelize([[1], [2]], 1), columns);
  await assert.rejects(async () => {
    for await (const _batch of provider.scan({ columns: [{ name: 'missing' }] })) {}
  }, /Unknown DataFrame column missing/);
  const batches = [];
  for await (const batch of provider.scan({ columns })) batches.push(batch);
  assert.equal(batches[0].vectors[0].get(1), 2);
  assert.throws(() => batches[0].vectors[0].get(2), /unknown row/);
});

test('table adapters report malformed provider rows', async () => {
  const columns = [{ name: 'id', type: 'integer' }];
  const session = {
    sqlSession: {
      async stream() {
        return { columns, rows: (async function* () { yield []; })() };
      },
    },
  };
  const provider = new DataFrame(session, 'SELECT id', {}).asTableProvider(columns);
  for await (const batch of provider.scan({ columns })) {
    assert.throws(() => batch.vectors[0].get(0), /does not match its schema/);
  }
});

test('cancelled collection preserves its reason when iterator cleanup throws', async () => {
  const reason = new Error('cancelled');
  const controller = new AbortController();
  const source = {
    [Symbol.asyncIterator]() { return this; },
    next() { controller.abort(reason); return new Promise(() => {}); },
    return() { throw new Error('cleanup failed'); },
  };
  await assert.rejects(collectAsync(source, controller.signal), (error) => error === reason);
});
