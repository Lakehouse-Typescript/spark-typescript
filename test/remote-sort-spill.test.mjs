import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

import { SparkConf, SparkContext, SparkWorkerServer } from '../dist/index.js';
import { ShuffleBlockStore } from '../dist/shuffle-store.js';

const authToken = 'spark-worker-sort-spill-test-token';

test('remote sort spills worker runs and transfers bounded shuffle chunks', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-remote-sort-spill-'));
  const spillRuns = [];
  const chunkedBlocks = [];
  const originalWriteParts = ShuffleBlockStore.prototype.writeParts;
  t.mock.method(ShuffleBlockStore.prototype, 'writeParts', async function (address, parts) {
    if (address.contextId === 'remote-sort') spillRuns.push(address);
    if (address.chunkIndex !== undefined && address.chunkIndex > 0) {
      chunkedBlocks.push(address);
    }
    return originalWriteParts.call(this, address, parts);
  });

  const workers = await Promise.all([0, 1].map((index) =>
    SparkWorkerServer.start({
      authToken,
      shuffleDirectory: join(directory, `worker-${index}`),
    }),
  ));
  const context = new SparkContext(
    new SparkConf()
      .setMaster('remote')
      .setExecutors(workers.map((worker) => worker.url), authToken)
      .set('spark.memory.limit', '1KiB'),
  );
  try {
    const expected = Array.from({ length: 48 }, (_, value) => [
      value,
      `value-${value}-${'x'.repeat(400)}`,
    ]);
    const sorted = context.parallelizePairs(expected.toReversed(), 6).sortByKey(true, 4);
    assert.deepEqual(await sorted.collect(), expected);
    assert.ok(spillRuns.length > 0);

    const redistributed = await sorted.partitionBy(3).collect();
    assert.deepEqual(
      redistributed.toSorted((left, right) => left[0] - right[0]),
      expected,
    );
    assert.ok(chunkedBlocks.length > 0);
  } finally {
    await context.stop();
    await Promise.all(workers.map((worker) => worker.close()));
    await rm(directory, { recursive: true, force: true });
  }
});
