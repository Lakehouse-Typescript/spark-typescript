import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { serialize } from 'node:v8';
import { SparkConf, SparkContext, SparkWorkerServer } from '../dist/index.js';
import { INTERNAL_FACTORY_TOKEN } from '../dist/internal.js';
import { createParallelizedPlan } from '../dist/remote.js';
import { ShuffleBlockStore } from '../dist/shuffle-store.js';

const token = 'lease-validation-test-token-0123456789';

test('driver validates shuffle replies and selects a replacement worker', async (t) => {
  let payload = { ok: true, result: [0], blockCounts: [0] };
  let endpoint;
  t.mock.method(globalThis, 'fetch', async (url, options) => {
    if (options.method !== 'POST') return new Response(null, { status: 204 });
    endpoint = String(url);
    return new Response(serialize(payload), { headers: {
      'content-type': 'application/vnd.spark-typescript.task',
    } });
  });
  const context = new SparkContext(new SparkConf({ master: 'remote' })
    .setExecutors(['http://127.0.0.1:12345', 'http://127.0.0.1:12346'], token));
  t.after(() => context.stop());
  const task = { jobId: 0, stageId: 0, partitionId: 0, attemptNumber: 0,
    signal: new AbortController().signal };
  const output = { contextId: 'c', shuffleId: 's', numPartitions: 1, partitionMode: 'pairs' };
  const run = () => context._runRemoteShuffleMap(INTERNAL_FACTORY_TOKEN,
    createParallelizedPlan([[['a', 1]]]), task, output, 'http://127.0.0.1:12345');
  const result = await run();
  assert.equal(result.endpoint, 'http://127.0.0.1:12346');
  assert.match(endpoint, /12346/);
  output.measureBytes = true;
  await run(); // Workers from earlier releases only report block counts.
  for (const blockBytes of [[-1], [2], [], [0, 0], Array(1)]) {
    payload = { ok: true, result: [], blockCounts: [0], blockBytes };
    await assert.rejects(run(), /invalid shuffle byte counts/);
  }
  payload = { ok: true, result: [0], blockCounts: [-1] };
  await assert.rejects(run(), /invalid shuffle block counts/);
  payload = { ok: true, result: [0], blockCounts: [0, 0] };
  await assert.rejects(run(), /invalid shuffle block counts/);
});

test('worker releases active contexts and rejects renewal during cleanup', { timeout: 15000 }, async (t) => {
  const worker = await SparkWorkerServer.start({ authToken: token, contextLeaseMs: 10000 });
  t.after(() => worker.close());
  const headers = { authorization: `Bearer ${token}` };
  const request = (path, method, body) => fetch(worker.url + path, {
    method, headers, ...(body === undefined ? {} : { body: serialize(body) }),
  });
  assert.equal((await fetch(worker.url + '/v1/contexts/c', { method: 'PUT' })).status, 401);
  assert.equal((await request('/v1/contexts/unused', 'DELETE')).status, 204);
  const task = {
    contextId: 'c', jobId: 0, stageId: 0, partitionId: 0, attemptNumber: 0,
    plan: { source: { kind: 'parallelized', partitions: [[1]] }, operations: [{
      kind: 'mapPartitions', fn: { captures: {}, source:
        `async function* (values) {
          const signal = TaskContext.get().signal;
          await new Promise((resolve) => {
            if (signal.aborted) resolve();
            else signal.addEventListener('abort', resolve, { once: true });
          });
          await new Promise((resolve) => setTimeout(resolve, 250));
          yield* values;
        }` },
    }] },
  };
  const running = request('/v1/tasks', 'POST', task);
  for (let index = 0; worker.activeTaskCount === 0 && index < 500; index += 1) await delay(10);
  assert.equal(worker.activeTaskCount, 1);
  const releasing = request('/v1/contexts/c', 'DELETE');
  let renewal;
  for (let index = 0; index < 100; index += 1) {
    renewal = await request('/v1/contexts/c', 'PUT');
    if (renewal.status === 409) break;
    await delay(5);
  }
  assert.equal(renewal.status, 409);
  assert.equal((await releasing).status, 204);
  const response = await running;
  assert.equal(response.status, 503);
  await response.arrayBuffer();
});

test('worker retries context cleanup after a storage failure', async (t) => {
  const worker = await SparkWorkerServer.start({ authToken: token });
  t.after(() => worker.close());
  const original = ShuffleBlockStore.prototype.deleteContext;
  let fail = true;
  t.mock.method(ShuffleBlockStore.prototype, 'deleteContext', async function (...args) {
    if (fail) { fail = false; throw new Error('storage unavailable'); }
    return original.apply(this, args);
  });
  const request = (method) => fetch(worker.url + '/v1/contexts/retry', {
    method, headers: { authorization: `Bearer ${token}` },
  });
  assert.equal((await request('PUT')).status, 204);
  assert.equal((await request('DELETE')).status, 409);
  assert.equal((await request('DELETE')).status, 204);
});

test('worker validates context identifiers and transport options', async (t) => {
  await assert.rejects(SparkWorkerServer.start({ authToken: token, allowInsecureHttp: 1 }), /boolean/);
  const worker = await SparkWorkerServer.start({ authToken: token });
  t.after(() => worker.close());
  const response = await fetch(worker.url + '/v1/tasks', {
    method: 'POST', headers: { authorization: `Bearer ${token}` },
    body: serialize({ contextId: '../bad', jobId: 0, stageId: 0, partitionId: 0,
      attemptNumber: 0, plan: { source: { kind: 'parallelized', partitions: [[1]] }, operations: [] } }),
  });
  assert.equal(response.status, 400);
});
