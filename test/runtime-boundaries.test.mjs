import fs from 'node:fs/promises';
import { syncBuiltinESMExports } from 'node:module';
import assert from 'node:assert/strict';
import { mkdtemp, open, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { deserialize, serialize } from 'node:v8';

import { SparkConf, SparkContext, SparkWorkerServer } from '../dist/index.js';
import { writeCheckpointPartition } from '../dist/checkpoint.js';
import { defineRemoteTask } from '../dist/remote.js';

test('checkpoint writes fail cleanly when the filesystem makes no progress', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-checkpoint-write-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const handle = await open(join(directory, 'probe'), 'w');
  const prototype = Object.getPrototypeOf(handle);
  await handle.close();
  await rm(join(directory, 'probe'));
  t.mock.method(prototype, 'write', async () => ({ bytesWritten: 0 }));
  const context = { partitionId: 0, signal: new AbortController().signal };
  await assert.rejects(writeCheckpointPartition(directory, 1, context, (async function* () {
    yield 'value';
  })()), /write made no progress/);
  assert.deepEqual(await readdir(directory), []);
});

test('a busy checkpoint directory preserves the partition error and gets cleaned up', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-checkpoint-cleanup-'));
  const context = new SparkContext(new SparkConf().setMaster('local[1]'));
  const original = fs.rm;
  let busy = true;
  const mock = t.mock.method(fs, 'rm', async (path, options) => {
    if (busy && typeof path === 'string' && path.startsWith(join(directory, 'rdd-'))) {
      busy = false;
      throw Object.assign(new Error('checkpoint directory busy'), { code: 'ENOTEMPTY' });
    }
    return original(path, options);
  });
  syncBuiltinESMExports();
  try {
    context.setCheckpointDir(directory);
    const values = context.parallelize([1], 1);
    values._writeCheckpointPartition = async () => { throw new Error('checkpoint partition failed'); };
    values.checkpoint();
    await assert.rejects(values.count(), /checkpoint partition failed/);
    assert.equal(busy, false);
    assert.equal(values.isCheckpointed(), false);
    await context.stop();
    assert.deepEqual(await readdir(directory), []);
  } finally {
    mock.mock.restore();
    syncBuiltinESMExports();
    await context.stop();
    await rm(directory, { recursive: true, force: true });
  }
});

test('nested task failures cancel the local iterator', async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[2]'));
  const other = new SparkContext(new SparkConf().setMaster('local[1]'));
  t.after(() => Promise.all([context.stop(), other.stop()]));
  const foreign = other.parallelize([1], 1);
  await assert.rejects(context.iteratePartitions(foreign).next(), /different SparkContext/);
  const source = context.parallelize([1], 1).map(() => { throw new Error('map failed'); });
  await assert.rejects(source.repartition(2).toLocalIterator().next(), /map failed/);
});

test('remote task captures and range comparators validate their boundaries', async (t) => {
  const token = 'runtime-boundary-local-token';
  const worker = await SparkWorkerServer.start({ authToken: token });
  const context = new SparkContext(new SparkConf().setMaster('remote')
    .setExecutors([worker.url], token).set('spark.task.maxFailures', '1'));
  t.after(async () => { await context.stop(); await worker.close(); });
  assert.throws(() => context.task((value) => value, { [Symbol('name')]: 1 }), /names must be strings/);
  assert.throws(() => defineRemoteTask((value) => value, { [Symbol('name')]: 1 }), /names must be strings/);
  assert.throws(() => context.task((value) => value, { fn: () => 1 }), /serializable/);
  assert.throws(() => context.parallelize([() => 1], 1), /serializable/);
  assert.throws(() => context.broadcast(() => 1), /serializable/);
  const invalidCompare = context.task(() => NaN);
  await assert.rejects(context.parallelizePairs([['a', 1], ['b', 2]], 1)
    .sortByKey(true, 2, invalidCompare).collect(), /comparator must return a finite number/);
  assert.deepEqual(await context.parallelizePairs([], 3).sortByKey(true, 2).collect(), []);
  const missing = context.parallelize([1], 1);
  missing._remotePlanFor = async () => undefined;
  await assert.rejects(missing.repartition(2).collect(), /no worker plan/);
});

test('worker reports invalid operations and missing broadcasts', async (t) => {
  const token = 'worker-boundary-local-token';
  const worker = await SparkWorkerServer.start({ authToken: token });
  t.after(() => worker.close());
  await assert.rejects(SparkWorkerServer.start({ authToken: token, port: Number(new URL(worker.url).port) }),
    { code: 'EADDRINUSE' });
  const headers = { authorization: `Bearer ${token}` };
  const plan = { source: { kind: 'parallelized', partitions: [[1]] }, operations: [] };
  const task = (operations) => ({ jobId: 0, stageId: 0, partitionId: 0, attemptNumber: 0,
    plan: { ...plan, operations } });
  const send = (body) => fetch(`${worker.url}/v1/tasks`, { method: 'POST', headers, body: serialize(body) });
  const invalid = [
    [{ kind: 'sample', withReplacement: false, fraction: 0.5, seed: 1, fn: {} }, /sample operation/],
    [{ kind: 'sampleByKey', withReplacement: false, seed: 1, fractions: [], fn: {} }, /sampleByKey operation/],
    [{ kind: 'sampleByKeyExact', selections: [], fn: {} }, /exact sample operation/],
  ];
  for (const [operation, message] of invalid) {
    const response = await send(task([operation]));
    assert.equal(response.status, 400);
    assert.match((await response.json()).error, message);
  }
  const invalidCombine = task([]);
  invalidCombine.shuffleOutput = { contextId: 'context', shuffleId: 'shuffle', numPartitions: 1,
    partitionMode: 'pairs', mapSideCombine: 'invalid' };
  const rejected = await send(invalidCombine);
  assert.equal(rejected.status, 400);
  assert.match((await rejected.json()).error, /map-side combiner/);
  const missing = await send(task([{ kind: 'map', fn: { source: '() => value.value',
    captures: { value: { __sparkBroadcast: true, contextId: 'missing', id: 3 } } } }]));
  assert.equal(missing.status, 500);
  assert.match(deserialize(Buffer.from(await missing.arrayBuffer())).error.message, /Broadcast 3 is not available/);
  for (const [path, method, requestHeaders, status] of [
    ['/v1/shuffles/context/shuffle', 'DELETE', {}, 401],
    ['/v1/shuffles/%20/shuffle', 'DELETE', headers, 400],
    ['/v1/broadcasts/%ZZ', 'DELETE', headers, 400],
    ['/v1/shuffles/context/shuffle/9007199254740999/0/0', 'GET', headers, 400],
  ]) {
    const response = await fetch(`${worker.url}${path}`, { method, headers: requestHeaders });
    assert.equal(response.status, status, path);
    await response.arrayBuffer();
  }
});

test('remote pipe runs registered context and element callbacks', async (t) => {
  const token = 'pipe-boundary-local-token';
  const worker = await SparkWorkerServer.start({ authToken: token });
  const context = new SparkContext(new SparkConf().setMaster('remote').setExecutors([worker.url], token));
  t.after(async () => { await context.stop(); await worker.close(); });
  const printPipeContext = context.task(async (write) => { await write('header'); });
  const printRDDElement = context.task(async (value, write) => { await write(`value=${value}`); });
  const result = await context.parallelize(['a', 'b'], 1).pipe(
    [process.execPath, '-e', 'process.stdin.pipe(process.stdout)'],
    { env: { SPARK_PIPE_TEST: '1' }, bufferSize: 1, encoding: 'utf8', separateWorkingDir: true,
      printPipeContext, printRDDElement },
  ).collect();
  assert.deepEqual(result, ['header', 'value=a', 'value=b']);
});
