import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import test from 'node:test';

import { ShuffleBlockStore } from '../dist/shuffle-store.js';
import { SparkConf, SparkContext } from '../dist/index.js';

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
