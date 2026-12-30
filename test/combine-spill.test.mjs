import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import test from 'node:test';

import { ShuffleBlockStore } from '../dist/shuffle-store.js';
import { SparkConf, SparkContext } from '../dist/index.js';

for (const spill of [false, true]) {
  test(`reduceByKey isolates mutable inputs ${spill ? 'on disk' : 'in memory'}`, async (t) => {
    const conf = new SparkConf().setMaster('local[2]');
    if (spill) { conf.set('spark.memory.limit', '1k'); }
    const context = new SparkContext(conf);
    t.after(() => context.stop());
    const input = [1, 2, 3, 4].map(n => ['a', { values: [n] }]);
    const original = structuredClone(input);
    const pairs = context.parallelizePairs(input, 2).cache();
    const reduced = pairs.reduceByKey((left, right) => {
      left.values.push(...right.values);
      return left;
    }, 1);
    const reversed = pairs.reduceByKey(async (left, right) => {
      right.values.unshift(...left.values);
      return right;
    }, 1);
    for (let run = 0; run < 2; run++) {
      assert.deepEqual(await reduced.collect(), [['a', { values: [1, 2, 3, 4] }]]);
      assert.deepEqual(await reversed.collect(), [['a', { values: [1, 2, 3, 4] }]]);
      assert.deepEqual(await pairs.collect(), original);
      assert.deepEqual(input, original);
    }

    const grouped = await pairs.groupByKey(1).collectAsMap();
    assert.deepEqual(grouped.get('a'), original.map(([, value]) => value));
    grouped.get('a')[0].values.push(99);
    assert.deepEqual(await pairs.collect(), original);

    // A reducer can convert local class instances to plain values before shuffling.
    class Amount {
      constructor(value) { this.value = value; }
      plus(other) { return { value: this.value + other.value }; }
    }
    const amounts = context.parallelizePairs([['a', new Amount(2)], ['a', new Amount(3)]], 1);
    assert.deepEqual(await amounts.reduceByKey((a, b) => a.plus(b)).collect(), [['a', { value: 5 }]]);
  });
}

test('combineByKey spills map-side combiners and removes local files after collection', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-combine-spill-test-'));
  const context = new SparkContext(new SparkConf({
    master: 'local[1]',
    defaultParallelism: 1,
  }).set('spark.memory.limit', '1k').set('spark.local.dir', directory));
  const originalWriteParts = ShuffleBlockStore.prototype.writeParts;
  let writeCount = 0;
  ShuffleBlockStore.prototype.writeParts = async function (...args) {
    writeCount += 1;
    return await originalWriteParts.apply(this, args);
  };

  try {
    const pairs = context.parallelize(
      Array.from({ length: 1_000 }, (_, value) => [value % 100, value]),
      4,
    ).mapToPair((pair) => pair);
    const combined = pairs.combineByKey(
      (value) => value,
      (left, right) => left + right,
      (left, right) => left + right,
      4,
    );
    const result = await combined.collect();

    assert.ok(writeCount > 1, `expected multiple spill blocks, received ${writeCount}`);
    assert.deepEqual(
      [...result].sort((left, right) => left[0] - right[0]),
      Array.from({ length: 100 }, (_, key) => [key, 10 * key + 4_500]),
    );
    assert.equal(await combined.count(), 100n);
    assert.deepEqual(await readdir(directory), []);
  } finally {
    ShuffleBlockStore.prototype.writeParts = originalWriteParts;
    await context.stop();
    await rm(directory, { recursive: true, force: true });
  }
});

test('combineByKey validates an opt-in memory limit', async () => {
  const context = new SparkContext(new SparkConf({ master: 'local[1]' })
    .set('spark.memory.limit', 'one gigabyte'));
  try {
    const pairs = context.parallelize([[1, 1]], 1).mapToPair((pair) => pair);
    await assert.rejects(
      pairs.combineByKey((value) => value, (left, right) => left + right,
        (left, right) => left + right).collect(),
      { code: 'INVALID_ARGUMENT' },
    );
  } finally {
    await context.stop();
  }
});

test('combineByKey reads multiple packed slices for one reducer', async () => {
  const context = new SparkContext(new SparkConf({ master: 'local[1]', defaultParallelism: 1 })
    .set('spark.memory.limit', '1MiB'));
  try {
    const result = await context.parallelize(
      Array.from({ length: 10_000 }, (_, key) => [key, 1]),
      1,
    ).mapToPair((pair) => pair).combineByKey(
      (value) => value,
      (left, right) => left + right,
      (left, right) => left + right,
      1,
    ).collect();

    assert.equal(result.length, 10_000);
    assert.deepEqual(result[0], [0, 1]);
    assert.deepEqual(result.at(-1), [9_999, 1]);
  } finally {
    await context.stop();
  }
});

test('growing combiners spill before they exceed the memory limit', async () => {
  const context = new SparkContext(new SparkConf({
    master: 'local[1]', defaultParallelism: 1,
  }).set('spark.memory.limit', '16k'));
  const originalWriteParts = ShuffleBlockStore.prototype.writeParts;
  let writeCount = 0;
  ShuffleBlockStore.prototype.writeParts = async function (...args) {
    writeCount += 1;
    return await originalWriteParts.apply(this, args);
  };
  try {
    // Two keys never fill the limit by their number, only by their growth.
    const pairs = context.range(0, 20_000, 1, 1).mapToPair((value) => [value % 2, value]);
    const lists = await pairs.combineByKey(
      (value) => [value],
      (list, value) => { list.push(value); return list; },
      (left, right) => [...left, ...right],
      1,
    ).collectAsMap();
    assert.ok(writeCount > 3, `expected several spills, received ${writeCount}`);
    for (const key of [0, 1]) {
      assert.deepEqual([...lists.get(key)].sort((left, right) => left - right),
        Array.from({ length: 10_000 }, (_, index) => 2 * index + key));
    }
  } finally {
    ShuffleBlockStore.prototype.writeParts = originalWriteParts;
    await context.stop();
  }
});

test('combiners that outgrow their merged values stay near the memory limit', async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[1]').set('spark.memory.limit', '1m'));
  t.after(() => context.stop());
  let largest = 0;
  const text = (value) => (value < 1_024 ? 'x' : 'y'.repeat(50_000));
  const lengths = await context.range(0, 1_300, 1, 1).keyBy(() => 1).combineByKey(
    (value) => ({ parts: [text(value)], size: 1 }),
    (combined, value) => {
      const part = text(value);
      combined.parts.push(part);
      combined.size += part.length;
      largest = Math.max(largest, combined.size);
      return combined;
    },
    (left, right) => ({ parts: [...left.parts, ...right.parts], size: left.size + right.size }),
  ).mapValues(({ parts }) => parts.length).collect();
  assert.deepEqual(lengths, [[1, 1_300]]);
  assert.ok(largest < 3_000_000, `a combiner reached ${largest} bytes`);
});
