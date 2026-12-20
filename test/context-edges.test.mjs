import assert from 'node:assert/strict';
import test from 'node:test';

import {
  DoubleAccumulator, LongAccumulator, SparkConf, SparkContext, SparkWorkerServer,
} from '../dist/index.js';
import { INTERNAL_FACTORY_TOKEN } from '../dist/internal.js';

const token = 'local-context-test-token';

test('context validates master, parallelism and executor settings', () => {
  const remote = (urls, authToken = token) => new SparkConf({
    master: 'remote', executorUrls: urls, executorToken: authToken,
  });
  for (const conf of [
    remote([]), remote(['http://localhost'], 'short'),
    remote(['http://localhost', '']), remote(['invalid']),
    remote(['ftp://localhost']), remote(['http://localhost?query=1']),
    remote(['http://localhost', 'http://localhost/']),
    new SparkConf({ master: 'local', executorUrls: ['http://localhost'] }),
    new SparkConf({ master: 'local', defaultParallelism: 0 }),
    new SparkConf().setMaster('local').set('spark.task.maxFailures', '0'),
  ]) assert.throws(() => new SparkContext(conf), { code: 'INVALID_ARGUMENT' });
  assert.throws(() => new SparkContext(new SparkConf().setMaster('cluster')),
    { code: 'UNSUPPORTED_MASTER' });
});

test('remote tasks validate captures and their owning context', async (t) => {
  const worker = await SparkWorkerServer.start({ authToken: token });
  const local = new SparkContext(new SparkConf().setMaster('local'));
  const remote = new SparkContext(new SparkConf().setMaster('remote')
    .setExecutors([worker.url], token));
  t.after(async () => {
    await Promise.all([local.stop(), remote.stop()]);
    await worker.close();
  });
  assert.throws(() => remote.task(null), { code: 'INVALID_ARGUMENT' });
  assert.throws(() => remote.task(() => 1, null), { code: 'INVALID_ARGUMENT' });
  assert.throws(() => remote.task(() => 1, []), { code: 'INVALID_ARGUMENT' });
  assert.throws(() => remote.task(() => 1, { [Symbol('capture')]: 1 }),
    { code: 'INVALID_ARGUMENT' });
  assert.throws(() => remote.task(() => 1, { value: () => 1 }), { code: 'INVALID_ARGUMENT' });
  assert.throws(() => remote.task(() => 1, { 'invalid-name': 1 }), { code: 'INVALID_ARGUMENT' });
  for (const value of [new LongAccumulator(), new DoubleAccumulator(), local.broadcast(1)]) {
    assert.throws(() => remote.task(() => 1, { value }), { code: 'INVALID_ARGUMENT' });
  }
  assert.throws(() => remote.parallelize([() => 1]), { code: 'INVALID_ARGUMENT' });
  assert.throws(() => remote.broadcast(() => 1), { code: 'INVALID_ARGUMENT' });
  assert.throws(() => remote._remoteBroadcastCaptureValue('other', 0), { code: 'BROADCAST_DESTROYED' });
  assert.throws(() => local._remoteShufflePlanProvider(local.emptyRDD(), 1),
    { code: 'INVALID_ARGUMENT' });
  await assert.rejects(local._runRemotePartition(INTERNAL_FACTORY_TOKEN, {}, {
    jobId: 0, stageId: 0, partitionId: 0, attemptNumber: 0, signal: new AbortController().signal,
  }), { code: 'INVALID_ARGUMENT' });
  await assert.rejects(remote._runRemotePartition(Symbol(), {}, {
    jobId: 0, stageId: 0, partitionId: 0, attemptNumber: 0, signal: new AbortController().signal,
  }), { code: 'INVALID_ARGUMENT' });
});

test('file inputs reject non-file paths', { skip: process.platform === 'win32' }, async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local'));
  t.after(() => context.stop());
  await assert.rejects(context.textFile('/dev/null', 1).collect(), { code: 'INVALID_ARGUMENT' });
  await assert.rejects(context.wholeTextFiles('/dev/null', 1).collect(), { code: 'INVALID_ARGUMENT' });
});
