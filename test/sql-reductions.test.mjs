import { mergePartitionGroups, PartitionExpressionFallback } from '../dist/execution/index.js';
import assert from 'node:assert/strict';
import test from 'node:test';
import { SparkConf, SparkContext, SparkWorkerServer } from '../dist/index.js';
import { rddTableProvider, SparkSession } from '../dist/sql.js';

const schema = [
  { name: 'id', type: 'integer', nullable: false },
  { name: 'k', type: 'bigint' },
  { name: 'active', type: 'boolean' },
];
const data = [[0, 7n, true], [1, null, true], [2, 7, false], [3, 7n, false],
  [4, 7n, false], [5, 9007199254740993n, true], [6, null, false]];
const top = {
  capacity: 4,
  keys: [
    { slot: 2, direction: -1, nullsFirst: false },
    { slot: 0, direction: 1, nullsFirst: true },
  ],
};

for (const remote of [false, true]) {
  test('SQL partition reductions on ' + (remote ? 'two remote workers' : 'local partitions'), async t => {
    const conf = new SparkConf().setMaster('local[2]');
    const workers = [];
    if (remote) {
      const authToken = 'spark-sql-worker-test-token-0123456789';
      t.after(async () => Promise.all(workers.map(worker => worker.close())));
      for (let i = 0; i < 2; i++) workers.push(await SparkWorkerServer.start({ authToken }));
      conf.setMaster('remote').setExecutors(workers.map(worker => worker.url), authToken);
    }
    const sc = new SparkContext(conf);
    t.after(() => sc.stop());
    const rows = sc.parallelize(data, 4);
    const source = rddTableProvider(rows, schema);
    assert.equal(await source.countRows({}), 7n);
    const columns = [schema[2], schema[0], schema[1]];
    const plan = { keys: [2], calls: [
      { op: 'count', slot: null }, { op: 'count', slot: 2 }, { op: 'sum', slot: 2 }, { op: 'avg', slot: 1 },
    ] };
    const parts = source.aggregatePartitions({ columns }, plan);
    const merged = mergePartitionGroups(plan, 3, parts, () => {}, () => {});
    assert.deepEqual(await Array.fromAsync(merged), [
      [null, null, 7n, 4n, 4n, 28n, 2.25],
      [null, null, null, 2n, 0n, null, 3.5],
      [null, null, 9007199254740993n, 1n, 1n, 9007199254740993n, 5],
    ]);
    const filteredPlan = {
      keys: [],
      calls: [
        { op: 'count', slot: null, filter: {
          kind: 'and', left: { kind: 'boolean', slot: 0 },
          right: { kind: 'or',
            left: { kind: 'compare', slot: 2, op: '>=', value: 7n },
            right: { kind: 'null', slot: 2, negated: false } },
        } },
        { op: 'sum', slot: 1, filter: {
          kind: 'not', child: { kind: 'boolean', slot: 0 },
        } },
      ],
    };
    const filtered = source.aggregatePartitions({ columns }, filteredPlan);
    assert.deepEqual(await Array.fromAsync(mergePartitionGroups(
      filteredPlan, 3, filtered, () => {}, () => {},
    )), [[null, null, null, 3n, 15n]]);
    const overflowing = source.aggregatePartitions({ columns }, {
      keys: [], calls: [{ op: 'sum', slot: null, expression: {
        kind: 'binary', type: 'integer', op: '*',
        left: { kind: 'slot', slot: 1, type: 'integer' },
        right: { kind: 'literal', value: 2147483647n, type: 'integer' },
      } }],
    });
    await assert.rejects(Array.fromAsync(overflowing), PartitionExpressionFallback);
    const batches = await Array.fromAsync(source.scan({ columns, partitionTopN: top }));
    assert.equal(batches.length, 1);
    assert.equal(batches[0].rowCount, 4);
    assert.deepEqual([0, 1, 2, 3].map(i => batches[0].vectors[1].get(i)), [5, 2, 3, 4]);
    // A tie at the cutoff spans multiple partitions. Keep the earliest input rows.
    const [tied] = await Array.fromAsync(source.scan({ columns, partitionTopN: {
      capacity: 5, keys: [{ slot: 0, direction: -1, nullsFirst: false }],
    } }));
    assert.deepEqual(Array.from({ length: tied.rowCount }, (_, i) => tied.vectors[1].get(i)),
      [0, 1, 5, 2, 3]);
    const spark = new SparkSession(sc);
    spark.registerTable('items', source);
    assert.deepEqual(await spark.sql('SELECT COUNT(*) FROM items').collect(), [[7n]]);
    assert.deepEqual(await spark.sql('SELECT COUNT(*) FROM items WHERE id < 2').collect(), [[2n]]);
    assert.deepEqual(await spark.sql(
      'SELECT active, COUNT(*), SUM(id * 2) FROM items ' +
      'WHERE k >= 7 AND active IS NOT FALSE GROUP BY active',
    ).collect(), [[true, 2n, 10n]]);
    assert.deepEqual(await spark.sql(
      'SELECT active, COUNT(*) FROM items WHERE k IS NULL GROUP BY active ORDER BY active',
    ).collect(), [[false, 1n], [true, 1n]]);
    assert.deepEqual(await spark.sql(
      'SELECT active, SUM(id) FROM items WHERE id + 1 > 5 GROUP BY active ORDER BY active',
    ).collect(), [[false, 6n], [true, 5n]]);

    assert.deepEqual(await spark.sql(
      'SELECT COUNT(*) FILTER (WHERE active AND (k >= 7 OR k IS NULL)), ' +
      'SUM(id) FILTER (WHERE NOT active), AVG(id) FILTER (WHERE k IS NOT NULL) FROM items',
    ).collect(), [[3n, 15n, 2.8]]);
    const labels = [...schema, { name: 'label', type: 'string' }];
    const labeled = data.map((row, i) => [...row, i === 6 ? null : i % 2 ? 'y' : 'x']);
    spark.registerTable('labels', rddTableProvider(sc.parallelize(labeled, 4), labels));
    assert.deepEqual(await spark.sql(
      "SELECT COUNT(*) FILTER (WHERE label = 'x' AND active IS NOT FALSE), " +
      "COUNT(*) FILTER (WHERE NOT (label = 'x')) FROM labels",
    ).collect(), [[1n, 3n]]);
    assert.deepEqual(await spark.sql(
      'SELECT SUM(id * 2), COUNT(k + 1), AVG(id - 1) FROM items',
    ).collect(), [[42n, 5n, 2]]);
    await assert.rejects(
      spark.sql('SELECT SUM(id * 2147483647) FROM items').collect(),
      /range|overflow/i,
    );
    assert.deepEqual(await spark.sql(
      'SELECT id FROM items ORDER BY k DESC NULLS LAST, active LIMIT 3 OFFSET 1',
    ).collect(), [[2], [3], [4]]);
    if (remote) assert.ok(workers.every(worker => worker.completedTaskCount > 0));
    const invalid = rddTableProvider(sc.parallelize([...data, [null, null, true]], 3), schema);
    await assert.rejects(invalid.countRows({}), /does not match its schema/);
    await assert.rejects(Array.fromAsync(invalid.aggregatePartitions({ columns }, plan)), /does not match its schema/);
    await assert.rejects(Array.fromAsync(invalid.scan({ columns, partitionTopN: top })), /does not match its schema/);
    const signal = AbortSignal.abort(new Error('stopped'));
    await assert.rejects(source.countRows({ signal }), /stopped/);
    await assert.rejects(Array.fromAsync(source.aggregatePartitions({ columns, signal }, plan)), /stopped/);
  });
}

test('SQL counts and Top-N close invalid input early and preserve source failures', async t => {
  const sc = new SparkContext(new SparkConf().setMaster('local[1]').set('spark.task.maxFailures', '1'));
  t.after(() => sc.stop());
  const columns = [schema[0]];
  const readTop = rows => Array.fromAsync(rddTableProvider(rows, columns).scan({
    columns, partitionTopN: { capacity: 1, keys: [{ slot: 0, direction: 1, nullsFirst: true }] },
  }));
  let closed = 0;
  const invalid = sc.range(0, 1).mapPartitions(async function* () {
    try {
      yield [1];
      yield [null];
      assert.fail('read past the first invalid row');
    } finally {
      closed++;
    }
  });
  await assert.rejects(rddTableProvider(invalid, columns).countRows({}), /column id .* received null/);
  assert.equal(closed, 1);
  await assert.rejects(readTop(invalid), /column id .* received null/);
  assert.equal(closed, 2);

  const failure = new Error('input failed');
  const failed = sc.range(0, 2).map(id => {
    if (id === 1) throw failure;
    return [id];
  });
  await assert.rejects(rddTableProvider(failed, columns).countRows({}), error => error === failure);
  await assert.rejects(readTop(failed), error => error === failure);
});

test('partition flushes preserve group order and merge repeated keys', async t => {
  const sc = new SparkContext(new SparkConf().setMaster('local[2]'));
  t.after(() => sc.stop());
  const columns = [schema[0]];
  const rows = Array.from({ length: 4100 }, (_, i) => [i % 4096]);
  const source = rddTableProvider(sc.parallelize(rows, 1), columns);
  const plan = { keys: [0], calls: [{ op: 'count', slot: null }] };
  const partials = source.aggregatePartitions({ columns }, plan);
  const result = await Array.fromAsync(mergePartitionGroups(plan, 1, partials, () => {}, () => {}));
  assert.deepEqual(result, Array.from({ length: 4096 }, (_, i) => [i, i < 4 ? 2n : 1n]));
});

test('partition aggregates keep scalar, null and composite keys distinct', async t => {
  const sc = new SparkContext(new SparkConf().setMaster('local[1]'));
  t.after(() => sc.stop());
  const columns = [{ name: 'label', type: 'string' }, { name: 'id', type: 'bigint' }];
  const rows = [[null, 7], ['null', 7n], [null, 7n], ['[null]', null], ['null', null]];
  const source = rddTableProvider(sc.parallelize(rows, 1), columns);
  const counts = keys => Array.fromAsync(source.aggregatePartitions({ columns }, {
    keys, calls: [{ op: 'count', slot: null }],
  }), group => [group.keys, group.states[0].count]);

  assert.deepEqual(await counts([]), [[[], 5n]]);
  assert.deepEqual(await counts([0]), [[[null], 2n], [['null'], 2n], [['[null]'], 1n]]);
  assert.deepEqual(await counts([1]), [[[7n], 3n], [[null], 2n]]);
  assert.deepEqual(await counts([1, 0]), [
    [[7n, null], 2n], [[7n, 'null'], 1n], [[null, '[null]'], 1n], [[null, 'null'], 1n],
  ]);
});

test('remote SQL joins preserve duplicate pairs and isolate null composite keys', async t => {
  const authToken = 'spark-sql-worker-test-token-0123456789';
  const workers = [];
  t.after(async () => Promise.all(workers.map(worker => worker.close())));
  for (let i = 0; i < 2; i++) workers.push(await SparkWorkerServer.start({ authToken }));
  const sc = new SparkContext(new SparkConf().setMaster('remote')
    .setExecutors(workers.map(worker => worker.url), authToken));
  t.after(() => sc.stop());
  const broadcasts = [];
  const broadcast = sc.broadcast.bind(sc);
  sc.broadcast = index => {
    const handle = broadcast(index);
    broadcasts.push({ handle, size: index.size });
    return handle;
  };
  const columns = [schema[1], { name: 's', type: 'string' }, schema[0]];
  const input = data => rddTableProvider(sc.parallelize(data, 3), columns)
    .joinInput({ columns }, [0, 1]);
  const a = input([[1, 'x', 1], [1n, 'x', 2], [null, 'x', 3], [1, 'y', 4]]);
  const b = input([[1n, 'x', 5], [1, 'x', 6], [null, 'x', 7], [2, 'y', 8]]);
  for (const [mode, expected] of Object.entries({
    inner: ['15', '16', '25', '26'],
    left: ['15', '16', '25', '26', '3-', '4-'],
    right: ['-7', '-8', '15', '16', '25', '26'],
    full: ['-7', '-8', '15', '16', '25', '26', '3-', '4-'],
    semi: ['1-', '2-'], anti: ['3-', '4-'],
  })) {
    const before = broadcasts.length;
    const output = await Array.fromAsync(a.join(b, mode));
    assert.equal(broadcasts.length - before, mode === 'full' ? 0 : 1);
    assert.ok(broadcasts.every(({ handle }) => handle.isDestroyed));
    assert.deepEqual(output.map(row => String(row[2] ?? '-') + (row[5] ?? '-')).sort(), expected);
  }
  const small = input([[1n, 'x', 9]]);
  assert.deepEqual((await Array.fromAsync(small.join(a, 'inner'))).map(row => [row[2], row[5]]).sort(),
    [[9, 1], [9, 2]]);
  assert.equal(broadcasts.at(-1).size, 1);
  const cursor = a.join(small, 'left')[Symbol.asyncIterator]();
  await cursor.next();
  assert.equal(broadcasts.at(-1).handle.isDestroyed, false);
  await cursor.return();
  assert.equal(broadcasts.at(-1).handle.isDestroyed, true);
  const beforeFallback = broadcasts.length;
  const threshold = 'spark.sql.autoBroadcastJoinThreshold';
  sc.conf.set(threshold, '128');
  const wide = input([[1n, 'x'.repeat(512), 9]]);
  assert.equal((await Array.fromAsync(a.join(wide, 'left'))).length, 4);
  sc.conf.set(threshold, '-1');
  assert.equal((await Array.fromAsync(a.join(b, 'inner'))).length, 4);
  assert.equal(broadcasts.length, beforeFallback);
  sc.conf.set(threshold, '1048576');
  const transformed = rddTableProvider(sc.parallelize([[1n, 'x', 9]], 2)
    .map(sc.task(row => row)), columns).joinInput({ columns }, [0, 1]);
  assert.equal((await Array.fromAsync(a.join(transformed, 'left'))).length, 4);
  assert.equal(broadcasts.length, beforeFallback);
  const cached = sc.parallelize([[1n, 'x', 9]], 2).cache();
  const cachedInput = rddTableProvider(cached, columns).joinInput({ columns }, [0, 1]);
  assert.equal((await Array.fromAsync(a.join(cachedInput, 'left'))).length, 4);
  assert.equal(broadcasts.length, beforeFallback);
  await cached.count();
  const cachedBroadcasts = broadcasts.length;
  assert.equal((await Array.fromAsync(a.join(cachedInput, 'left'))).length, 4);
  assert.equal(broadcasts.length, cachedBroadcasts + 1);
  assert.equal(broadcasts.at(-1).handle.isDestroyed, true);
  cached.unpersist();
  const beforeInvalid = broadcasts.length;
  const bad = input([[1n, 'x', null]]);
  await assert.rejects(Array.fromAsync(a.join(bad, 'inner')), /does not match its schema/);
  await assert.rejects(Array.fromAsync(bad.join(a, 'left')), /does not match its schema/);
  assert.equal(broadcasts.length, beforeInvalid + 1);
  assert.equal(broadcasts.at(-1).handle.isDestroyed, true);
  const signal = AbortSignal.abort(new Error('cancelled'));
  await assert.rejects(Array.fromAsync(a.join(b, 'inner', signal)), /cancelled/);
  assert.equal(broadcasts.length, beforeInvalid + 1);
  sc.conf.set(threshold, '-2');
  await assert.rejects(Array.fromAsync(a.join(b, 'inner')), /autoBroadcastJoinThreshold/);
  assert.ok(workers.every(worker => worker.completedTaskCount > 0));
});

test('SQL shuffle reads coalesce small reducers and split skewed map ranges', async t => {
  const authToken = 'spark-sql-adaptive-test-token-0123456789';
  const workers = [];
  t.after(async () => Promise.all(workers.map(worker => worker.close())));
  for (let i = 0; i < 2; i++) workers.push(await SparkWorkerServer.start({ authToken }));
  const sc = new SparkContext(new SparkConf().setMaster('remote')
    .setExecutors(workers.map(worker => worker.url), authToken)
    .set('spark.sql.autoBroadcastJoinThreshold', '-1'));
  t.after(() => sc.stop());
  const columns = [schema[0], schema[1], { name: 'payload', type: 'string' }];
  const input = (rows, n) => rddTableProvider(sc.parallelize(rows, n), columns)
    .joinInput({ columns }, [1]);
  const run = async (a, b, mode, target) => {
    sc.conf.set('spark.sql.adaptive.advisoryPartitionSizeInBytes', String(target));
    const { value, metrics } = await sc.withJobMetrics(() => Array.fromAsync(a.join(b, mode)));
    assert.equal(metrics.length, 1);
    return { rows: value.map(row => [row[0], row[3]]).sort(), tasks: metrics[0].taskCount };
  };
  const small = input(Array.from({ length: 16 }, (_, i) => [i, i, '']), 8);
  const baseline = await run(small, small, 'inner', 0);
  const combined = await run(small, small, 'inner', 65536);
  assert.deepEqual(combined.rows, baseline.rows);
  assert.equal(baseline.tasks, 24);
  assert.equal(combined.tasks, 17);
  const hot = input(Array.from({ length: 32 }, (_, i) => [i, 1, 'x'.repeat(1024)]), 8);
  const lookup = input([[50, 1, ''], [51, 1, '']], 1);
  const split = await run(hot, lookup, 'left', 4096);
  assert.equal(split.tasks, 17);
  assert.deepEqual(split.rows, Array.from({ length: 32 }, (_, i) => [[i, 50], [i, 51]]).flat().sort());
  const reverse = await run(lookup, hot, 'right', 4096);
  assert.equal(reverse.tasks, 17);
  assert.deepEqual(reverse.rows, split.rows.map(([a, b]) => [b, a]).sort());
  const full = await run(hot, lookup, 'full', 4096);
  assert.equal(full.tasks, 10);
  assert.deepEqual(full.rows, split.rows);
  const empty = input([], 2);
  assert.deepEqual(await run(empty, empty, 'inner', 4096), { rows: [], tasks: 4 });
});
