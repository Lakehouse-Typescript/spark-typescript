import assert from 'node:assert/strict';
import test from 'node:test';

import { SparkConf, SparkContext } from '../dist/index.js';
import { EvaluationContext } from '../dist/execution.js';

function evaluation(context, signal) {
  return new EvaluationContext(context, 0, signal, {
    parallelism: 1, maxFailures: 1, onTaskFailure() {},
  });
}

test('a failed cached partition can be evaluated again', async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local'));
  t.after(() => context.stop());
  let attempts = 0;
  const cached = context.parallelize([1], 1).map((value) => {
    if (++attempts === 1) throw new Error('first attempt failed');
    return value;
  }).cache();
  const signal = new AbortController().signal;
  await assert.rejects(cached.computePartition(0, evaluation(context, signal)).next(), /first attempt failed/);
  assert.deepEqual(await cached.computePartition(0, evaluation(context, signal)).next(), { value: 1, done: false });
  assert.equal(attempts, 2);
});

test('unpersist releases a waiting evaluation after the cache owner is cancelled', async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local'));
  t.after(() => context.stop());
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  const ownerSignal = new AbortController();
  const waitingSignal = new AbortController();
  let attempts = 0;
  const cached = context.parallelize([1], 1).map(async (value) => {
    if (++attempts === 1) { started.resolve(); await release.promise; }
    return value;
  }).cache();
  const owner = assert.rejects(cached.computePartition(0, evaluation(context, ownerSignal.signal)).next(),
    /owner cancelled/);
  await started.promise;
  const waiting = cached.computePartition(0, evaluation(context, waitingSignal.signal)).next();
  cached.unpersist();
  ownerSignal.abort(new Error('owner cancelled'));
  release.resolve();
  await owner;
  assert.deepEqual(await waiting, { value: 1, done: false });
  assert.equal(attempts, 2);
});
