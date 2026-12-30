import assert from 'node:assert/strict';
import test from 'node:test';

import * as connect from '../dist/connect.js';
import * as thrift from '../dist/thrift.js';
import { DataFrame, SparkSession } from '../dist/sql.js';

test('server adapters expose the SQL package APIs', async () => {
  const [sqlConnect, sqlThrift] = await Promise.all([
    import('spark-sql/connect'), import('spark-sql/thrift'),
  ]);
  assert.equal(connect.SparkSession, sqlConnect.SparkSession);
  assert.deepEqual(Object.keys(connect), Object.keys(sqlConnect));
  assert.equal(thrift.connectSparkThrift, sqlThrift.connectSparkThrift);
});

test('DataFrame operations validate inputs and preserve SQL results', async (t) => {
  const session = SparkSession.builder().config({ a: true }).config('b', 2).getOrCreate();
  const other = new SparkSession();
  t.after(() => Promise.all([session.stop(), other.stop()]));
  assert.throws(() => SparkSession.builder().config('a'), /value is required/);
  assert.throws(() => session.sql(' '), /must not be empty/);
  const rows = session.sparkContext.parallelize([[1, 'abcdefgh'], [1, 'abcdefgh'], [2, null]], 2);
  const schema = [{ name: 'id', type: 'integer' }, { name: 'name', type: 'string' }];
  assert.throws(() => other.createDataFrame(rows, schema), /belong/);
  assert.throws(() => session.createDataFrame(rows, []), /at least one/);
  assert.throws(() => session.createDataFrame(rows, [schema[0], schema[0]]), /unique/);
  assert.throws(() => session.createDataFrame(rows, [{ name: ' ', type: 'string' }]), /non-empty/);
  const frame = session.createDataFrame(rows, schema, 'people`table');
  assert.deepEqual(await frame.where('id = 2').collect(), [[2, null]]);
  assert.deepEqual(await frame.distinct().orderBy('id').collect(), [[1, 'abcdefgh'], [2, null]]);
  assert.deepEqual(await frame.agg('COUNT(*) AS total').collect(), [[3n]]);
  assert.match(await frame.show(2, { truncate: 4 }), /a\.\.\./);
  assert.match(await frame.show(2, { truncate: false }), /abcdefgh/);
  assert.match(await frame.show(3), /null/);
  assert.throws(() => frame.limit(-1), /limit/);
  assert.throws(() => frame.where(' '), /filter/);
  assert.throws(() => frame.groupBy(' '), /groupBy/);
  assert.throws(() => frame.agg(), /agg/);
  assert.throws(() => frame.groupBy('id').agg(), /agg/);
  await assert.rejects(frame.show(-1), /show/);
  await assert.rejects(frame.show(1, { truncate: -1 }), /truncate/);
  await assert.rejects(other.registerDataFrameAsTable(frame, 'other'), /different/);
  const badRows = session.sparkContext.parallelize([[1], [2, undefined]], 1);
  const invalid = session.createDataFrame(badRows, schema);
  await assert.rejects(invalid.collect(), /does not match/);
  const undefinedRows = session.sparkContext.parallelize([[1, undefined]], 1);
  await assert.rejects(session.createDataFrame(undefinedRows, schema).collect(), /does not match/);
});

test('DataFrame table scans project batches and combine cancellation signals', async () => {
  const columns = [{ name: 'id', type: 'integer' }];
  const querySignal = new AbortController();
  const scanSignal = new AbortController();
  let observed;
  let closed = false;
  const session = {
    _assertActive() {},
    sqlSession: {
      async stream(_query, options) {
        observed = options.signal;
        return {
          columns,
          rows: (async function* () {
            try { for (let id = 0; id < 4097; id += 1) yield [id]; }
            finally { closed = true; }
          })(),
        };
      },
    },
  };
  const frame = new DataFrame(session, 'SELECT id', { signal: querySignal.signal });
  const provider = frame.asTableProvider(columns);
  await assert.rejects(async () => {
    for await (const _batch of provider.scan({ columns: [{ name: 'missing' }] })) {}
  }, /Unknown DataFrame column/);
  const batches = [];
  for await (const batch of provider.scan({ columns, signal: scanSignal.signal })) batches.push(batch);
  assert.equal(closed, true);
  assert.deepEqual(batches.map(({ rowCount }) => rowCount), [4096, 1]);
  assert.equal(batches[1].vectors[0].get(0), 4096);
  assert.throws(() => batches[1].vectors[0].get(-1), /unknown row/);
  scanSignal.abort(new Error('scan stopped'));
  assert.equal(observed.aborted, true);
  assert.equal(observed.reason.message, 'scan stopped');
});

test('RDD-backed DataFrames stream across batch boundaries', async (t) => {
  const session = new SparkSession();
  t.after(() => session.stop());
  const values = Array.from({ length: 4097 }, (_, id) => [id]);
  const frame = session.createDataFrame(
    session.sparkContext.parallelize(values, 3), [{ name: 'id', type: 'integer' }],
  );
  assert.deepEqual(await frame.collect(), values);
});

test('display handles SQL values and unusual provider values', async () => {
  const circular = {};
  circular.self = circular;
  const columns = ['nil', 'long', 'object', 'circular'].map((name) => ({ name, type: 'string' }));
  const session = {
    _assertActive() {},
    sqlSession: {
      async stream() {
        return { columns, rows: (async function* () { yield [null, 12n, { a: 1 }, circular]; })() };
      },
    },
  };
  const output = await new DataFrame(session, 'SELECT values', {}).show(1, { truncate: false });
  assert.match(output, /null/);
  assert.match(output, /12/);
  assert.match(output, /\{"a":1\}/);
  assert.match(output, /\[object Object\]/);
});

test('show reads column names and values from the same live snapshot', async t => {
  const session = new SparkSession();
  t.after(() => session.stop());
  let opens = 0;
  let closed = 0;
  const frame = new DataFrame(session, 'SELECT * FROM changing', {}, async () => {
    const version = ++opens;
    return {
      async stream() {
        return {
          columns: [{ name: 'snapshot_' + version, type: 'integer' }],
          rows: (async function* () {
            try { yield [version]; }
            finally { closed++; }
          })(),
        };
      },
    };
  });
  assert.match(await frame.show(), /snapshot_1[^]*\| 1 +\|/);
  assert.match(await frame.show(), /snapshot_2[^]*\| 2 +\|/);
  assert.equal(opens, 2);
  assert.equal(closed, 2);
});

test('RDD counts still validate rows and honor configured SQL limits', async t => {
  const session = new SparkSession();
  t.after(() => session.stop());
  const columns = [{ name: 'id', type: 'integer', nullable: false }];
  const invalid = session.createDataFrame(session.sparkContext.parallelize([[1], [null]], 2), columns);
  await assert.rejects(invalid.count(), /does not match/);
  await assert.rejects(invalid.where('id < 0').count(), /does not match/);
  for (const name of ['maxScannedRows', 'maxResultRows']) {
    const limited = new SparkSession(undefined, { access: 'restricted', limits: { [name]: 1 } });
    t.after(() => limited.stop());
    const frame = limited.createDataFrame(limited.sparkContext.parallelize([[1], [2]], 1), columns);
    await assert.rejects(frame.count(), { limitName: name });
    await assert.rejects(frame.filter('id > 0').count(), { limitName: name });
  }
});
