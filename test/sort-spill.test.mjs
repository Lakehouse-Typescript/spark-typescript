import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import test from 'node:test';

import { SparkConf, SparkContext } from '../dist/index.js';
import { ShuffleBlockStore } from '../dist/shuffle-store.js';

test('sortByKey spills bounded sorted runs and merges them in order', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-sort-spill-test-'));
  const context = new SparkContext(new SparkConf({
    master: 'local[2]',
    defaultParallelism: 2,
  }).set('spark.memory.limit', '1KiB').set('spark.local.dir', directory));
  const originalWriteParts = ShuffleBlockStore.prototype.writeParts;
  let writeCount = 0;
  ShuffleBlockStore.prototype.writeParts = async function (...args) {
    writeCount += 1;
    return await originalWriteParts.apply(this, args);
  };

  try {
    const rows = Array.from({ length: 600 }, (_, value) => [value % 31, value]);
    for (const ascending of [true, false]) {
      const partitions = await context.parallelizePairs(rows, 4)
        .sortByKey(ascending, 3).collectPartitions();
      const actual = partitions.flat();
      const expected = [...rows].sort((left, right) => ascending
        ? left[0] - right[0]
        : right[0] - left[0]);
      assert.deepEqual(actual, expected);
    }

    assert.ok(writeCount > 10, `expected spilled and merged runs, received ${writeCount}`);
    assert.deepEqual(await readdir(directory), []);
  } finally {
    ShuffleBlockStore.prototype.writeParts = originalWriteParts;
    await context.stop();
    await rm(directory, { recursive: true, force: true });
  }
});
