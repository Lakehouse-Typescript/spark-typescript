import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

import {
  defaultPartition, SparkConf, SparkContext, SparkWorkerServer, TaskContext,
} from '../dist/index.js';
import { structuralKey } from '../dist/structural-key.js';

const token = 'intersection-test-token';

test('intersection shuffles a wide key only once per map partition', async (t) => {
  const worker = await SparkWorkerServer.start({ authToken: token, maxResponseBytes: 8192 });
  const context = new SparkContext(new SparkConf().setMaster('remote')
    .setExecutors([worker.url], token).set('spark.task.maxFailures', '1'));
  t.after(async () => { await context.stop(); await worker.close(); });

  // One copy fits in a block. A [key, key] record exceeds the worker limit.
  const key = 'x'.repeat(5000);
  const input = context.parallelize([key, key, key], 1);
  const maps = t.mock.method(context, '_runRemoteShuffleMap');
  assert.deepEqual(await input.intersection(input).collect(), [key]);
  // Sending all three copies in separate blocks would also fit the byte limit.
  const outputs = await Promise.all(maps.mock.calls.map(call => call.result));
  assert.deepEqual(outputs.map(output => output.blockCounts), [[1], [1]]);
});

for (const remote of [false, true]) {
  test(`intersection preserves structural keys and partition IDs (${remote ? 'remote' : 'local'})`, async (t) => {
    const worker = remote ? await SparkWorkerServer.start({ authToken: token }) : undefined;
    const conf = new SparkConf({ master: remote ? 'remote' : 'local[2]' });
    if (worker) conf.setExecutors([worker.url], token);
    const context = new SparkContext(conf);
    t.after(async () => { await context.stop(); await worker?.close(); });

    const left = context.parallelize([{ a: 1, b: 2 }, null, 0, undefined, NaN, [1], [1], 3, 3], 3);
    const right = context.parallelize([[1], NaN, -0, null, { b: 2, a: 1 }, [1], 6, 6], 2);
    const shared = left.intersection(right, 3);
    const expected = [[], [], []];
    for (const key of [{ a: 1, b: 2 }, null, 0, NaN, [1]]) {
      expected[defaultPartition(key, 3)].push(key);
    }
    assert.deepEqual(await shared.collectPartitions(), expected);
    const encoded = context.parallelize([structuralKey([1])], 1);
    assert.deepEqual(await shared.intersection(encoded, 1).collect(), []);
    assert.deepEqual(await context.emptyRDD().intersection(right).collect(), []);

    // A union before the shuffle would shift the right input's task IDs.
    const ids = context.range(0, 3, 1, 3);
    const observed = ids.map(context.task(() => TaskContext.get().partitionId));
    assert.deepEqual(await ids.intersection(observed).collect(), [0, 1, 2]);
  });
}

test('intersection combines duplicates across local spills and cleans up the files', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-intersection-'));
  const context = new SparkContext(new SparkConf({ master: 'local[2]' })
    .set('spark.local.dir', directory).set('spark.memory.limit', '4k')
    .set('spark.shuffle.reduceBuckets', '4'));
  t.after(async () => {
    await context.stop();
    await rm(directory, { recursive: true, force: true });
  });
  const left = context.range(0, 1024, 1, 4).map(i => i % 128);
  const right = context.range(0, 1024, 1, 2).map(i => i % 128 + 64);
  const { value, metrics } = await context.withJobMetrics(() => left.intersection(right, 2).collect());
  assert.deepEqual(value.sort((a, b) => a - b), Array.from({ length: 64 }, (_, i) => i + 64));
  const attempts = metrics[0].recentTaskAttempts;
  assert.ok(attempts.some(task => task.spillRuns > 1));
  assert.equal(attempts.reduce((n, task) => n + task.combineInputRecords, 0), 2048);
  assert.deepEqual(await readdir(directory), []);
});
