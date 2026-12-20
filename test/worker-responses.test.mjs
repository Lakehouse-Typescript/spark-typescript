import assert from 'node:assert/strict';
import test from 'node:test';
import { deserialize, serialize } from 'node:v8';

import { SparkWorkerServer } from '../dist/worker.js';

const token = 'local-worker-response-token';
const blockType = 'application/vnd.spark-typescript.shuffle-block';
const address = { contextId: 'context', shuffleId: 'shuffle', mapPartitionId: 0,
  attemptNumber: 0, reducePartitionId: 0 };
const leaf = { source: { kind: 'parallelized', partitions: [[1]] }, operations: [] };

test('worker reports response limits and shuffle write errors', async (t) => {
  const worker = await SparkWorkerServer.start({ authToken: token, maxResponseBytes: 200 });
  t.after(() => worker.close());
  const headers = { authorization: `Bearer ${token}` };
  async function send(path, method, value) {
    return fetch(`${worker.url}${path}`, { method, headers,
      ...(value === undefined ? {} : { body: serialize(value) }) });
  }
  const task = (plan, shuffleOutput) => ({ jobId: 0, stageId: 0, partitionId: 0,
    attemptNumber: 0, plan, ...(shuffleOutput === undefined ? {} : { shuffleOutput }) });
  const large = { ...leaf, source: { kind: 'parallelized', partitions: [['x'.repeat(500)]] } };
  assert.equal((await send('/v1/tasks', 'POST', task(large))).status, 413);
  const output = { contextId: 'context', shuffleId: 'shuffle', numPartitions: 1, partitionMode: 'pairs' };
  const invalid = await send('/v1/tasks', 'POST', task(leaf, output));
  assert.equal(invalid.status, 500);
  assert.match(deserialize(Buffer.from(await invalid.arrayBuffer())).error.message, /key-value pairs/);
  const oversized = { ...leaf, source: { kind: 'parallelized', partitions: [[['key', 'x'.repeat(500)]]] } };
  const oversizedResponse = await send('/v1/tasks', 'POST', task(oversized, output));
  assert.equal(oversizedResponse.status, 500);
  assert.match(deserialize(Buffer.from(await oversizedResponse.arrayBuffer())).error.message, /byte limit/);
  assert.equal((await send('/v1/shuffles', 'PUT', { address, records: ['x'.repeat(500)] })).status, 204);
  assert.equal((await send('/v1/shuffles/context/shuffle/0/0/0', 'GET')).status, 413);
  assert.equal((await send('/missing', 'GET')).status, 404);
  assert.equal((await send('/v1/broadcasts/context/999999999999999999999', 'DELETE')).status, 400);
});

test('worker reports shuffle response failures with their causes', async (t) => {
  const worker = await SparkWorkerServer.start({ authToken: token, maxResponseBytes: 200 });
  t.after(() => worker.close());
  const realFetch = globalThis.fetch;
  let response;
  t.mock.method(globalThis, 'fetch', async (url, options) => {
    if (String(url).startsWith(worker.url)) return realFetch(url, options);
    return response();
  });
  const plan = { source: { kind: 'shuffle', contextId: 'context', shuffleId: 'shuffle',
    reducePartitionId: 0, numPartitions: 1, mapOutputs: [{
      endpoint: 'http://127.0.0.1:12345', mapPartitionId: 0, attemptNumber: 0,
    }] }, operations: [] };
  const task = { jobId: 0, stageId: 0, partitionId: 0, attemptNumber: 0, plan };
  const typed = (body, extra = {}) => new Response(body, {
    headers: { 'content-type': blockType, ...extra },
  });
  const cases = [
    [() => { throw new Error('offline'); }, /unavailable/],
    [() => new Response(null, { status: 404 }), /HTTP 404/],
    [() => new Response(null, { status: 400 }), /HTTP 400/],
    [() => new Response('wrong type'), /content type/],
    [() => typed(Buffer.alloc(201), { 'content-length': '201' }), /byte limit/],
    [() => typed(new ReadableStream({ start(controller) {
      controller.enqueue(new Uint8Array(201)); controller.close();
    } })), /byte limit/],
    [() => typed(new ReadableStream({ start(controller) { controller.error(new Error('read failed')); } })),
      /could not be read/],
    [() => typed(serialize({ address: { ...address, shuffleId: 'other' }, records: [] })), /mismatched identifiers/],
  ];
  for (const [makeResponse, message] of cases) {
    response = makeResponse;
    const result = await realFetch(`${worker.url}/v1/tasks`, {
      method: 'POST', headers: { authorization: `Bearer ${token}` }, body: serialize(task),
    });
    assert.equal(result.status, 500);
    assert.match(deserialize(Buffer.from(await result.arrayBuffer())).error.message, message);
  }
});
