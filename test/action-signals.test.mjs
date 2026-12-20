import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

import { SparkConf, SparkContext } from '../dist/index.js';
import { DataFrame } from '../dist/sql.js';
import { buildJobPlan, runTasks } from '../dist/scheduler.js';

test('actions accept live cancellation signals and handle empty partitions', async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[2]'));
  t.after(() => context.stop());
  const signal = new AbortController().signal;
  const options = { signal };
  const source = context.parallelize([3, 1, 3], 5);
  const add = (a, b) => a + b;
  assert.deepEqual(await source.take(3, options), [3, 1, 3]);
  assert.deepEqual(await source.takeOrdered(2, undefined, options), [1, 3]);
  assert.deepEqual([...await source.countByValue(options)].sort(), [[1, 1n], [3, 2n]]);
  assert.equal(await source.reduce(add, options), 7);
  assert.equal(await source.aggregate(0, add, add, options), 7);
  assert.equal(await source.treeAggregate(0, add, add, 2, options), 7);
  assert.equal(await source.treeReduce(add, 2, options), 7);
  const visited = [];
  await source.foreach((value) => { visited.push(value); }, options);
  assert.deepEqual(visited.sort(), [1, 3, 3]);
  await source.foreachPartition(async (values) => { for await (const _value of values) {} }, options);
  const empty = context.emptyRDD(3);
  await assert.rejects(empty.reduce(add, options), { code: 'EMPTY_RDD' });
  await assert.rejects(empty.treeReduce(add, 2, options), { code: 'EMPTY_RDD' });
  assert.equal(await empty.aggregate(0, add, add, options), 0);
});

test('text files split on carriage returns and CRLF across read buffers', async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[2]'));
  const directory = await mkdtemp(join(tmpdir(), 'spark-split-boundary-'));
  t.after(async () => { await context.stop(); await rm(directory, { recursive: true, force: true }); });
  const path = join(directory, 'input');
  for (const [text, expected] of [
    ['abc\r\nz', ['abc', 'z']],
    ['abc\rz\n', ['abc', 'z']],
    ['a'.repeat(15) + '\r', ['a'.repeat(15)]],
    ['a'.repeat(131075) + '\r\nzxy', ['a'.repeat(131075), 'zxy']],
    ['a'.repeat(131075) + '\rzxy\n', ['a'.repeat(131075), 'zxy']],
  ]) {
    await writeFile(path, text);
    assert.deepEqual(await context.textFile(path, 2).collect(), expected);
  }
});

test('SQL streams close when cancelled during collection or counting', async () => {
  for (const method of ['collect', 'count']) {
    const controller = new AbortController();
    let closed = false;
    const session = { sqlSession: { async stream() {
      return { columns: [], rows: (async function* () {
        try { yield [1]; controller.abort(new Error('cancelled stream')); yield [2]; }
        finally { closed = true; }
      })() };
    } } };
    const frame = new DataFrame(session, 'SELECT 1', { signal: controller.signal });
    await assert.rejects(frame[method](), /cancelled stream/);
    assert.equal(closed, true);
  }
});

test('scheduler shares stages across a diamond and honors stage overrides', async () => {
  const shared = { id: 1, numPartitions: 1, dependencies: [] };
  const left = { id: 2, numPartitions: 1, dependencies: [{ kind: 'shuffle', rdd: shared }] };
  const right = { id: 3, numPartitions: 1, dependencies: [{ kind: 'shuffle', rdd: shared }] };
  const root = { id: 4, numPartitions: 1, dependencies: [
    { kind: 'shuffle', rdd: left }, { kind: 'shuffle', rdd: right },
  ] };
  const plan = buildJobPlan(root);
  assert.equal(plan.stages.length, 4);
  assert.deepEqual(plan.stages[1].parentStageIds, plan.stages[2].parentStageIds);
  const tasks = [undefined, 8].map((stageId, partitionId) => ({
    partitionId, ...(stageId === undefined ? {} : { stageId }),
    async run(task) { return task.stageId; },
  }));
  const signal = new AbortController().signal;
  assert.deepEqual(await runTasks({ sparkContext: {}, jobId: 0, parallelism: 2, tasks, signal, stageId: 7 }),
    [7, 8]);
  assert.deepEqual(await runTasks({ sparkContext: {}, jobId: 0, parallelism: 2, tasks, signal }), [0, 8]);
});
