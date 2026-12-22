import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setImmediate as nextTurn } from 'node:timers/promises';
import test from 'node:test';

import { SparkConf, SparkContext, SparkWorkerServer } from '../dist/index.js';

for (const mode of ['local', 'remote']) {
  test(`take reuses shuffle output across ${mode} partitions`, async (t) => {
    const token = 'take-shuffle-test-token-0123456789';
    const worker = mode === 'remote' ? await SparkWorkerServer.start({ authToken: token }) : undefined;
    const conf = new SparkConf().setMaster(worker ? 'remote' : 'local[2]');
    if (worker) conf.setExecutors([worker.url], token);
    const context = new SparkContext(conf);
    t.after(async () => { await context.stop(); await worker?.close(); });

    const visited = context.longAccumulator();
    const visit = context.task((value) => { visited.add(1n); return value; }, { visited });
    const source = context.parallelize([0, 1, 2, 3], 4).map(visit).repartition(4);
    assert.deepEqual(await source.take(4), [0, 1, 2, 3]);
    assert.equal(visited.value(), 4n);
  });

  test(`take stops ${mode} partitions at the requested limit`, async (t) => {
    const token = 'take-limit-test-token-0123456789';
    const worker = mode === 'remote' ? await SparkWorkerServer.start({ authToken: token }) : undefined;
    const conf = new SparkConf().setMaster(worker ? 'remote' : 'local[2]');
    if (worker) conf.setExecutors([worker.url], token);
    const context = new SparkContext(conf);
    t.after(async () => { await context.stop(); await worker?.close(); });

    const visited = context.longAccumulator();
    const visit = context.task((value) => { visited.add(1n); return value; }, { visited });
    const source = context.parallelize([0, 1, 2, 3, 4, 5], 2).map(visit);
    assert.deepEqual(await source.take(2), [0, 1]);
    assert.equal(visited.value(), 2n);
    assert.deepEqual(await context.parallelize([9], 4).take(2), [9]);
  });
}

test('take completes requested checkpoints after reaching its limit', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-take-checkpoint-'));
  const context = new SparkContext(new SparkConf().setMaster('local[2]'));
  t.after(async () => { await context.stop(); await rm(directory, { recursive: true, force: true }); });
  context.setCheckpointDir(directory);
  const source = context.range(0, 5, 1, 3).repartition(3);
  source.checkpoint();
  assert.deepEqual(await source.take(1), [0]);
  assert.equal(source.isCheckpointed(), true);
  assert.deepEqual(await source.collect(), [0, 3, 1, 4, 2]);
});

test('take cancels blocked input and releases its task slot', { timeout: 5000 }, async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[1]'));
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  const controller = new AbortController();
  t.after(async () => { release.resolve(); await context.stop(); });
  const visited = [];
  const source = context.range(0, 4, 1, 1).map(async (value) => {
    visited.push(value);
    if (value === 1) {
      started.resolve();
      await release.promise;
    }
    return value;
  });
  const cancelled = assert.rejects(source.take(3, { signal: controller.signal }), /cancel take/);
  await started.promise;
  controller.abort(new Error('cancel take'));
  await cancelled;
  let startedNext = false;
  const next = context.parallelize([9], 1).map((value) => {
    startedNext = true;
    return value;
  }).count();
  await nextTurn();
  assert.equal(startedNext, false);
  release.resolve();
  assert.equal(await next, 1n);
  await nextTurn();
  assert.deepEqual(visited, [0, 1]);
});
