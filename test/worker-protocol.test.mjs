import assert from 'node:assert/strict';
import test from 'node:test';
import { deserialize, serialize } from 'node:v8';

import { SparkWorkerServer } from '../dist/worker.js';

const token = 'local-worker-test-token';
const leaf = { source: { kind: 'parallelized', partitions: [[1, 2]], selectedPartitionId: 0 }, operations: [] };
const shuffle = { kind: 'shuffle', contextId: 'context', shuffleId: 'shuffle',
  reducePartitionId: 0, numPartitions: 1, mapOutputs: [] };
const descriptor = { source: '(value) => value', captures: {} };

test('worker validates task plans and reports malformed requests', async (t) => {
  const worker = await SparkWorkerServer.start({ authToken: token });
  t.after(() => worker.close());
  async function request(path, method, value) {
    return fetch(`${worker.url}${path}`, {
      method, headers: { authorization: `Bearer ${token}` }, body: serialize(value),
    });
  }
  const task = (plan, extra = {}) => ({
    jobId: 1, stageId: 2, partitionId: 0, attemptNumber: 0, plan, ...extra,
  });
  const valid = await request('/v1/tasks', 'POST', task(leaf));
  assert.equal(valid.status, 200);
  assert.deepEqual(deserialize(Buffer.from(await valid.arrayBuffer())).result, [1, 2]);

  const sources = [
    null, { kind: 'unknown' }, { ...leaf.source, partitions: [] },
    { ...leaf.source, selectedPartitionId: 1 },
    { kind: 'range', start: 0n, step: 0n, baseSize: 1n, extraItems: 0n,
      outputBigInt: true, numPartitions: 1 },
    { ...shuffle, numPartitions: 0 }, { ...shuffle, mapOutputs: [null] },
    { ...shuffle, mapOutputs: [{ endpoint: 'invalid', mapPartitionId: 0, attemptNumber: 0 }] },
    { ...shuffle, mapOutputs: [{ endpoint: 'http://localhost/?query', mapPartitionId: 0, attemptNumber: 0 }] },
    { kind: 'cogroup', numPartitions: 1, reducePartitionId: 1, left: shuffle, right: shuffle },
    { kind: 'cogroup', numPartitions: 2, reducePartitionId: 0, left: shuffle, right: shuffle },
    { kind: 'union', parent: leaf, parentPartitionId: -1, outputPartitionId: 0 },
    { kind: 'coalesce', parents: [], parentPartitionIds: [], outputPartitionId: 0 },
    { kind: 'coalesce', parents: [leaf, leaf], parentPartitionIds: [0, 0], outputPartitionId: 0 },
    { kind: 'cartesian', left: leaf, right: leaf, leftPartitionId: -1,
      rightPartitionId: 0, outputPartitionId: 0 },
    { kind: 'intersection', left: leaf, right: leaf, leftPartitionId: 0,
      rightPartitionId: 1, outputPartitionId: 0 },
    { kind: 'subtractByKey', left: leaf, right: leaf, leftPartitionId: 0,
      rightPartitionId: 1, outputPartitionId: 0 },
    { kind: 'zip', left: leaf, right: leaf, leftPartitionId: 1,
      rightPartitionId: 0, outputPartitionId: 0 },
    { kind: 'zipPartitions', left: leaf, right: leaf, leftPartitionId: 0,
      rightPartitionId: 0, outputPartitionId: 0, mapper: null },
  ];
  const operations = [
    null, { kind: 'unknown' }, { kind: 'sortByKey', ascending: 'yes' },
    { kind: 'sortByKey', ascending: true, fn: {} },
    { kind: 'takeOrdered', ascending: true, limit: 0 },
    { kind: 'zipWithIndex', start: -1n }, { kind: 'zipWithUniqueId', numPartitions: 0 },
    { kind: 'sample', withReplacement: false, fraction: 2, seed: 1 },
    { kind: 'sampleByKey', withReplacement: false, seed: 1, fractions: [['a']] },
    { kind: 'sampleByKeyExactCounts', fn: descriptor },
    { kind: 'sampleByKeyExact', selections: [['a', 0, -1n, 0]] },
    { kind: 'randomSplit', seed: 1, lowerBound: 0.5, upperBound: 0.2 },
    { kind: 'filterByKey' }, { kind: 'pipe', pipe: { command: [] } },
    { kind: 'pipe', pipe: { command: ['node'], encoding: 'invalid' } },
    { kind: 'pipe', pipe: { command: ['node'], printPipeContext: null } },
    { kind: 'combineByKey', combineByKey: null },
    { kind: 'combineByKey', combineByKey: { mergeCombiners: null } },
    { kind: 'keys', fn: descriptor }, { kind: 'map', fn: {} },
  ];
  const output = { contextId: 'context', shuffleId: 'shuffle', numPartitions: 1,
    partitionMode: 'roundRobin' };
  const invalidTasks = [
    null, task(leaf, { jobId: -1 }), task(null),
    ...sources.map((source) => task({ source, operations: [] })),
    ...operations.map((operation) => task({ ...leaf, operations: [operation] })),
    ...[null, { ...output, numPartitions: 0 }, { ...output, partitioner: descriptor },
      { ...output, mapSideCombine: {} }, { ...output, partitionMode: 'pairs', mapSideCombine: {} },
    ].map((shuffleOutput) => task(leaf, { shuffleOutput })),
  ];
  for (const invalid of invalidTasks) {
    const response = await request('/v1/tasks', 'POST', invalid);
    assert.equal(response.status, 400, JSON.stringify(invalid, (_, v) => typeof v === 'bigint' ? String(v) : v));
    assert.equal(typeof (await response.json()).error, 'string');
  }
  for (const [path, value] of [
    ['/v1/broadcasts', null], ['/v1/broadcasts', { __sparkBroadcast: true, contextId: '', id: 0 }],
    ['/v1/shuffles', null], ['/v1/shuffles', { address: {}, records: [] }],
  ]) {
    const response = await request(path, 'PUT', value);
    assert.equal(response.status, 400);
    await response.arrayBuffer();
  }
});

test('worker options validate addresses and limits', async () => {
  for (const options of [null, {}, { authToken: 'short' },
    { authToken: token, port: 65536 }, { authToken: token, maxRequestBytes: 0 },
    { authToken: token, maxResponseBytes: -1 }, { authToken: token, host: 1 },
    { authToken: token, host: ' ' }, { authToken: token, shuffleDirectory: ' ' },
    { authToken: token, advertisedHost: '' }, { authToken: token, advertisedHost: 'host/path' },
    { authToken: token, advertisedHost: 'host:1234' },
  ]) await assert.rejects(SparkWorkerServer.start(options), { code: 'INVALID_ARGUMENT' });
  const worker = await SparkWorkerServer.start({ authToken: token, advertisedHost: '[::1]' });
  try { assert.match(worker.url, /^http:\/\/\[::1\]:\d+$/); }
  finally { await worker.close(); }
});
