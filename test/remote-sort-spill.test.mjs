import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

import { SparkConf, SparkContext, SparkWorkerServer } from '../dist/index.js';

const authToken = 'spark-worker-sort-spill-test-token';

test('remote sort spills worker runs and transfers bounded shuffle chunks', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-remote-sort-spill-'));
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
    // Workers keep their files in threads, so the callbacks look for them.
    const spillRuns = context.longAccumulator();
    const chunkedBlocks = context.longAccumulator();
    const compare = context.task((left, right) => {
      const { readdirSync } = process.getBuiltinModule('node:fs');
      const paths = readdirSync(directory, { recursive: true });
      if (paths.some((path) => path.includes('runs-') && path.endsWith('.block'))) spillRuns.add(1);
      return left - right;
    }, { directory, spillRuns });
    const sorted = context.parallelizePairs(expected.toReversed(), 6).sortByKey(true, 4, compare);
    assert.deepEqual(await sorted.collect(), expected);
    assert.ok(spillRuns.value() > 0n);

    const findChunks = context.task(async function* (values) {
      const { readdirSync } = process.getBuiltinModule('node:fs');
      const paths = readdirSync(directory, { recursive: true });
      chunkedBlocks.add(paths.filter((path) => /\d+\.[1-9]\d*\.block$/u.test(path)).length);
      yield* values;
    }, { directory, chunkedBlocks });
    const redistributed = await sorted.partitionBy(3).mapPartitions(findChunks).collect();
    assert.deepEqual(
      redistributed.toSorted((left, right) => left[0] - right[0]),
      expected,
    );
    assert.ok(chunkedBlocks.value() > 0n);
  } finally {
    await context.stop();
    await Promise.all(workers.map((worker) => worker.close()));
    await rm(directory, { recursive: true, force: true });
  }
});
