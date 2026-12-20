import assert from 'node:assert/strict';
import test from 'node:test';
import { serialize } from 'node:v8';

import { SparkConf, SparkContext } from '../dist/index.js';
import { INTERNAL_FACTORY_TOKEN } from '../dist/internal.js';
import { createParallelizedPlan } from '../dist/remote.js';

const token = 'local-response-test-token';
const taskType = 'application/vnd.spark-typescript.task';
function taskResponse(payload, status = 200) {
  return new Response(serialize(payload), { status, headers: { 'content-type': taskType } });
}

test('driver reports executor response and accumulator errors', async (t) => {
  let response;
  t.mock.method(globalThis, 'fetch', async (_url, options) =>
    options.method === 'DELETE' ? new Response(null, { status: 204 }) : response());
  const context = new SparkContext(new SparkConf().setMaster('remote')
    .setExecutors(['http://127.0.0.1:12345'], token).set('spark.task.maxFailures', '1'));
  t.after(() => context.stop());
  const accumulator = context.longAccumulator();
  const rdd = context.parallelize([1], 1);
  for (const [makeResponse, code] of [
    [() => new Response('bad request', { status: 400 }), 'INVALID_ARGUMENT'],
    [() => new Response('unavailable', { status: 503 }), 'TASK_FAILED'],
    [() => taskResponse({ ok: false, error: { code: 'INVALID_ARGUMENT', message: 'bad task' } }, 500),
      'INVALID_ARGUMENT'],
    [() => taskResponse({ ok: true, result: 'invalid' }), 'TASK_FAILED'],
    [() => taskResponse({ ok: true, result: [], accumulatorUpdates: {} }), 'INVALID_ARGUMENT'],
    [() => taskResponse({ ok: true, result: [], accumulatorUpdates: [null] }), 'INVALID_ARGUMENT'],
    [() => taskResponse({ ok: true, result: [], accumulatorUpdates: [{ id: 0, kind: 'long', value: 1 }] }),
      'INVALID_ARGUMENT'],
    [() => taskResponse({ ok: true, result: [], accumulatorUpdates: [{ id: 1, kind: 'long', value: 1n }] }),
      'INVALID_ARGUMENT'],
  ]) {
    response = makeResponse;
    await assert.rejects(rdd.collect(), { code });
  }
  response = () => taskResponse({ ok: true, result: [],
    accumulatorUpdates: [{ id: 0, kind: 'long', value: 2n }] });
  await assert.rejects(context._runRemotePartition(INTERNAL_FACTORY_TOKEN, createParallelizedPlan([[1]]), {
    jobId: 0, stageId: 0, partitionId: 0, attemptNumber: 0, signal: new AbortController().signal,
  }), /active driver task/);
  assert.deepEqual(await rdd.collect(), []);
  assert.equal(accumulator.value(), 2n);
});

test('driver reports rejected broadcast uploads', async (t) => {
  let status = 400;
  t.mock.method(globalThis, 'fetch', async (_url, options) => {
    if (options.method === 'DELETE') return new Response(null, { status: 204 });
    if (options.method === 'PUT') return new Response('upload failed', { status });
    throw new Error('Unexpected task request');
  });
  const context = new SparkContext(new SparkConf().setMaster('remote')
    .setExecutors(['http://127.0.0.1:12345'], token).set('spark.task.maxFailures', '1'));
  t.after(() => context.stop());
  const value = context.broadcast(2);
  const task = context.task((item) => item * multiplier.value, { multiplier: value });
  const rdd = context.parallelize([3], 1).map(task);
  await assert.rejects(rdd.collect(), { code: 'INVALID_ARGUMENT' });
  status = 503;
  await assert.rejects(rdd.collect(), { code: 'TASK_FAILED' });
  value.destroy();
  await assert.rejects(rdd.collect(), /broadcast.*no longer available/);
});
