import assert from 'node:assert/strict';
import { access, mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { SparkConf, SparkContext, SparkWorkerServer, TaskContext } from '../dist/index.js';

test('worker maps use local threads, explicit captures and task context', async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[2]'));
  t.after(() => context.stop());
  const factor = 3;
  const rows = await context.parallelize([1, 2, 3, 4], 2).mapInWorkers((value) => ({
    value: value * factor,
    thread: process.getBuiltinModule('node:worker_threads').threadId,
    partition: TaskContext.get().partitionId,
  }), { factor }).collect();
  assert.deepEqual(rows.map(({ value }) => value), [3, 6, 9, 12]);
  assert.deepEqual(rows.map(({ partition }) => partition), [0, 0, 1, 1]);
  assert(rows.every(({ thread }) => thread > 0));
  assert.notEqual(rows[0].thread, rows[2].thread);
});

test('nested worker maps share the pool and failed tasks release workers', async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[1]'));
  t.after(() => context.stop());
  const input = context.range(0, 2050, 1, 1);
  const result = await input.mapInWorkers((value) => value + 1)
    .mapInWorkers((value) => value * 2).take(3);
  assert.deepEqual(result, [2, 4, 6]);
  await assert.rejects(input.mapInWorkers(() => { throw new Error('worker failure'); }).count(),
    /worker failure/);
  assert.deepEqual(await input.mapInWorkers((value) => value).take(2), [0, 1]);
  await assert.rejects(context.parallelize([new (class Value {})()], 1)
    .mapInWorkers((value) => value).collect(), { code: 'UNSUPPORTED_OPERATION' });
});

test('cancellation releases a busy local worker for later jobs', async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[1]'));
  const directory = await mkdtemp(join(tmpdir(), 'spark-thread-'));
  const marker = join(directory, 'started');
  const controller = new AbortController();
  t.after(async () => {
    controller.abort();
    await context.stop();
    await rm(directory, { recursive: true, force: true });
  });
  const pending = context.parallelize([1], 1).mapInWorkers(() => {
    process.getBuiltinModule('node:fs').writeFileSync(marker, 'started');
    const end = Date.now() + 5000;
    while (Date.now() < end) { /* bounded CPU work */ }
    return 1;
  }, { marker }).collect({ signal: controller.signal });
  const rejected = assert.rejects(pending, /cancelled/);
  const deadline = AbortSignal.timeout(5000);
  for (;;) {
    deadline.throwIfAborted();
    try { await access(marker); break; } catch { await delay(10); }
  }
  controller.abort(new Error('cancelled'));
  await rejected;
  assert.deepEqual(await context.parallelize([2], 1).mapInWorkers((value) => value * 2).collect(), [4]);
});

test('worker maps also use configured remote executors', async (t) => {
  const token = 'local-thread-remote-test-token';
  const worker = await SparkWorkerServer.start({ authToken: token });
  const context = new SparkContext(new SparkConf().setMaster('remote').setExecutors([worker.url], token));
  t.after(async () => { await context.stop(); await worker.close(); });
  const factor = 4;
  assert.deepEqual(await context.parallelize([2, 3], 2)
    .mapInWorkers((value) => value * factor, { factor }).collect(), [8, 12]);
});

test('a local worker thread that exits fails its task and is replaced', async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[1]'));
  t.after(() => context.stop());
  const input = context.parallelize([1, 2], 1);
  await assert.rejects(input.mapInWorkers(() => process.exit(3)).collect(),
    /Local worker exited with code 3/);
  assert.deepEqual(await input.mapInWorkers((value) => value + 1).collect(), [2, 3]);
});
