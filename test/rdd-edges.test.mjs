import assert from 'node:assert/strict';
import { mkdtemp, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

import { defaultPartition, SparkConf, SparkContext } from '../dist/index.js';

function localContext(t) {
  const context = new SparkContext(new SparkConf().setMaster('local[2]'));
  t.after(() => context.stop());
  return context;
}

test('partition transforms and keyed folds preserve independent state', async (t) => {
  const context = localContext(t);
  const rdd = context.parallelize([1, 2, 3, 4], 3);
  assert.deepEqual(await rdd.mapPartitions(async function* (values) {
    let sum = 0;
    for await (const value of values) sum += value;
    yield sum;
  }).collect(), [1, 2, 7]);
  assert.deepEqual(await rdd.mapPartitionsWithIndex(async (index, values) => {
    const result = [];
    for await (const value of values) result.push([index, value]);
    return result;
  }).collect(), [[0, 1], [1, 2], [2, 3], [2, 4]]);
  const pairs = context.parallelizePairs([['a', 1], ['b', 2], ['a', 3]], 2);
  assert.deepEqual([...await pairs.foldByKey(0, (a, b) => a + b).collectAsMap()].sort(),
    [['a', 4], ['b', 2]]);
  const zero = { values: [] };
  const grouped = await pairs.aggregateByKey(zero, (a, value) => {
    a.values.push(value);
    return a;
  }, (a, b) => ({ values: [...a.values, ...b.values] })).collectAsMap();
  assert.deepEqual(grouped.get('a').values.sort(), [1, 3]);
  assert.deepEqual(grouped.get('b').values, [2]);
  assert.deepEqual(zero, { values: [] });
  assert.deepEqual(await pairs.sortByKey(false, 2, (a, b) => a.localeCompare(b)).keys().collect(),
    ['b', 'a', 'a']);
});

test('RDD actions validate counts, seeds, partitions and contexts', async (t) => {
  const context = localContext(t);
  const other = localContext(t);
  const rdd = context.parallelize([1, 2], 2);
  const foreign = other.parallelize([1], 1);
  for (const operation of [
    () => rdd.coalesce(0), () => rdd.repartition(0), () => rdd.sortBy((x) => x, true, 0),
    () => rdd.zip(context.parallelize([1], 1)), () => rdd.zipPartitions(context.emptyRDD(), () => []),
    () => rdd.union(foreign), () => rdd.cartesian(foreign),
    () => context.union([rdd, foreign]), () => context.emptyRDD(-1),
    () => context.parallelize([], 0), () => rdd.sample(false, 0.5, NaN),
    () => rdd.randomSplit([]), () => rdd.randomSplit([0, 0]),
    () => rdd.randomSplit([1, -1]), () => rdd.randomSplit([1], NaN),
    () => rdd.mapToPair((x) => [x, x]).cogroup(foreign.mapToPair((x) => [x, x])),
    () => rdd.mapToPair((x) => [x, x]).partitionBy(0),
    () => rdd.mapToPair((x) => [x, x]).sampleByKey(false, new Map(), NaN),
    () => rdd.mapToPair((x) => [x, x]).sampleByKeyExact(false, null),
    () => context.range(0, 4, 0), () => context.range(0, 4n),
    () => context.range(0, 4.5),
  ]) assert.throws(operation, { code: 'INVALID_ARGUMENT' });
  await assert.rejects(rdd.take(-1), { code: 'INVALID_ARGUMENT' });
  await assert.rejects(rdd.takeSample(false, -1, 1), { code: 'INVALID_ARGUMENT' });
  await assert.rejects(rdd.takeSample(false, 1, NaN), { code: 'INVALID_ARGUMENT' });
  await assert.rejects(rdd.takeOrdered(-1), { code: 'INVALID_ARGUMENT' });
  await assert.rejects(rdd.treeReduce((a, b) => a + b, 0), { code: 'INVALID_ARGUMENT' });
  await assert.rejects(rdd.treeAggregate(0, (a, b) => a + b, (a, b) => a + b, 0),
    { code: 'INVALID_ARGUMENT' });
  await assert.rejects(context.emptyRDD().min(), { code: 'EMPTY_RDD' });
  await assert.rejects(context.emptyRDD().max(), { code: 'EMPTY_RDD' });
  assert.deepEqual(await rdd.takeSample(false, 0, 1), []);
  assert.deepEqual(await context.emptyRDD().takeSample(true, 3, 1), []);
  await assert.rejects(rdd.mapToPair((x) => [x, x]).partitionBy(2, () => -1).collect(),
    { code: 'INVALID_ARGUMENT' });
  await assert.rejects(context.runJob(foreign, () => 1), { code: 'INVALID_ARGUMENT' });
  await assert.rejects(context.runJob(rdd, () => 1, [2]), { code: 'INVALID_ARGUMENT' });
  assert.throws(() => context.plan(foreign), { code: 'INVALID_ARGUMENT' });
});

test('partition hashes handle primitive and identity keys', () => {
  const fn = () => 1;
  const keys = [null, undefined, true, false, 2n ** 48n, NaN, Infinity, 0.5,
    Symbol(), Symbol('key'), fn, { id: 1 }];
  for (const key of keys) {
    const partition = defaultPartition(key, 7);
    assert(Number.isInteger(partition) && partition >= 0 && partition < 7);
    assert.equal(defaultPartition(key, 7), partition);
  }
  assert.equal(defaultPartition({ id: 1 }, 7), defaultPartition({ id: 1 }, 7));
  assert.throws(() => defaultPartition('a', 0), { code: 'INVALID_ARGUMENT' });
});

test('text splits preserve line endings across boundaries', async (t) => {
  const context = localContext(t);
  const directory = await mkdtemp(join(tmpdir(), 'spark-lines-test-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const file = join(directory, 'input');
  for (const [contents, expected] of [
    ['a\nb\n', ['a', 'b']], ['a\r\nb', ['a', 'b']], ['a\rb\n', ['a', 'b']],
    ['abcdef', ['abcdef']], ['', []],
    [`${'a'.repeat(131073)}\r\nz`, ['a'.repeat(131073), 'z']],
  ]) {
    await writeFile(file, contents);
    assert.deepEqual(await context.textFile(file, 2).collect(), expected);
  }
  assert.throws(() => context.textFile(' '), { code: 'INVALID_ARGUMENT' });
  assert.throws(() => context.setCheckpointDir(' '), { code: 'INVALID_ARGUMENT' });
  assert.equal(context.getCheckpointDir(), null);
});

test('failed text output removes partial files', async (t) => {
  const context = localContext(t);
  const directory = await mkdtemp(join(tmpdir(), 'spark-output-test-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const output = join(directory, 'output');
  const rdd = context.parallelize([null, 42, 'text'], 2);
  await assert.rejects(rdd.saveAsTextFile(output, {
    stringify() { throw new Error('format failed'); },
  }), /format failed/);
  await assert.rejects(stat(output), { code: 'ENOENT' });
  await assert.rejects(rdd.saveAsTextFile(' '), { code: 'INVALID_ARGUMENT' });
  await rdd.saveAsTextFile(output);
});
