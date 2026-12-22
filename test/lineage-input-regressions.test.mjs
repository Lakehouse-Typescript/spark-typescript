import assert from 'node:assert/strict';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, relative } from 'node:path';
import test from 'node:test';
import { SparkConf, SparkContext } from '../dist/index.js';

function localContext(t) {
  const context = new SparkContext(new SparkConf().setMaster('local[2]'));
  t.after(() => context.stop());
  return context;
}

test('long transformation chains remain lazy and stack safe', async (t) => {
  const context = localContext(t);
  let rows = context.parallelize([1, 2, 3], 1);
  for (let index = 0; index < 6000; index += 1) rows = rows.map((value) => value + 1);
  assert.deepEqual(await rows.collect(), [6001, 6002, 6003]);
  assert.deepEqual(await rows.take(1), [6001]);

  let pairs = context.parallelizePairs([['a', 1], ['b', 2]], 1);
  for (let index = 0; index < 1700; index += 1) pairs = pairs.mapValues((value) => value + 1);
  assert.deepEqual(await pairs.collect(), [['a', 1701], ['b', 1702]]);
});

test('local file inputs accept globs and comma-separated paths', async (t) => {
  const context = localContext(t);
  const directory = await mkdtemp(join(tmpdir(), 'spark-input-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const nested = join(directory, 'nested');
  await mkdir(nested);
  const a = join(directory, 'a.txt');
  const b = join(directory, 'b.txt');
  const comma = join(directory, 'literal,name.txt');
  await Promise.all([
    writeFile(a, 'alpha\n'), writeFile(b, 'beta\n'), writeFile(comma, 'literal\n'),
    writeFile(join(nested, 'c.csv'), 'gamma\n'), writeFile(join(directory, '_SUCCESS'), ''),
  ]);
  assert.deepEqual(await context.textFile(`${a},${relative(process.cwd(), b)}`, 2).collect(),
    ['alpha', 'beta']);
  assert.deepEqual(await context.textFile(join(directory, '*.txt'), 2).collect(),
    ['alpha', 'beta', 'literal']);
  assert.deepEqual(await context.textFile(join(nested, '*.{csv,tsv}'), 1).collect(), ['gamma']);
  assert.deepEqual(await context.textFile(comma, 1).collect(), ['literal']);
  assert.deepEqual((await context.wholeTextFiles(`${a},${b}`, 2).collect())
    .map(([, contents]) => contents), ['alpha\n', 'beta\n']);
  await assert.rejects(context.textFile(join(directory, '*.missing'), 1).collect(), { code: 'ENOENT' });
});

test('equal object keys group and join after decimal values and property reordering', async (t) => {
  const context = localContext(t);
  const rows = context.parallelizePairs([
    [{ sku: 'a', price: 10 }, 1], [{ sku: 'b', price: 10.5 }, 1],
    [{ sku: 'a', price: JSON.parse('10.0') }, 1], [{ price: 10, sku: 'a' }, 1],
  ], 2);
  const grouped = await rows.reduceByKey((left, right) => left + right, 2).collect();
  assert.equal(grouped.length, 2);
  assert.equal(grouped.find(([key]) => key.sku === 'a')[1], 3);
  const other = context.parallelizePairs([[{ price: 10, sku: 'a' }, 9]], 1);
  assert.equal((await rows.join(other, 2).collect()).length, 3);
});

test('local source counts use known sizes and still respect checkpoints and caching', async (t) => {
  const context = localContext(t);
  const range = context.range(0n, 1_000_000_001n, 2n, 3);
  assert.equal(await range.count({ signal: AbortSignal.timeout(2000) }), 500_000_001n);
  assert.throws(() => range.checkpoint(), { code: 'INVALID_ARGUMENT' });
  const cached = context.range(0, 5, 1, 2).cache();
  assert.equal(await cached.count(), 5n);
  assert.deepEqual(await cached.collect(), [0, 1, 2, 3, 4]);
  assert.equal(await context.parallelize(['a', 'b', 'c'], 2).count(), 3n);
});

test('keyed combiners accept synchronous and asynchronous results', async (t) => {
  const context = localContext(t);
  const pairs = context.parallelizePairs([['a', 1], ['a', 2], ['a', 3]], 2);
  const result = await pairs.combineByKey(
    (value) => ({ then: (resolve) => resolve(value) }),
    async (total, value) => total + value,
    async (left, right) => left + right,
    1,
  ).collect();
  assert.deepEqual(result, [['a', 6]]);
});

test('local aggregate seeds retain ordinary class methods and independent state', async (t) => {
  const context = localContext(t);
  class Stats {
    constructor() { this.total = 0; this.values = []; }
    add(value) { this.total += value; this.values.push(value); return this; }
    merge(other) { this.total += other.total; this.values.push(...other.values); return this; }
  }
  const seed = new Stats();
  const pairs = context.parallelizePairs([['a', 1], ['b', 2], ['a', 3]], 3);
  const result = await pairs.aggregateByKey(seed, (stats, value) => stats.add(value),
    (left, right) => left.merge(right), 2).collectAsMap();
  assert(result.get('a') instanceof Stats);
  assert.equal(result.get('a').total, 4);
  assert.equal(result.get('b').total, 2);
  result.get('a').values.push(99);
  assert.deepEqual(result.get('b').values, [2]);
  assert.deepEqual(seed.values, []);
  const values = context.parallelize([1, 2, 3], 2);
  for (const aggregate of [values.aggregate.bind(values), values.treeAggregate.bind(values)]) {
    const stats = await aggregate(seed, (state, value) => state.add(value),
      (left, right) => left.merge(right));
    assert(stats instanceof Stats);
    assert.equal(stats.total, 6);
  }
  assert.deepEqual(seed.values, []);
});
