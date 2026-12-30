import assert from 'node:assert/strict';
import test from 'node:test';

import { SparkConf, SparkContext, SparkWorkerServer } from '../dist/index.js';
import { rddTableProvider } from '../dist/sql.js';
import { executeTaskWithRetries } from '../dist/execution.js';

class RecordingContext extends SparkContext {
  tasks = [];
  task(fn, captures) {
    const result = super.task(fn, captures);
    this.tasks.push({ fn, captures });
    return result;
  }
}

async function* values(...items) { yield* items; }
async function collect(items) {
  const result = [];
  for await (const item of items) result.push(item);
  return result;
}
function inTask(run) {
  return executeTaskWithRetries({ jobId: 0, stageId: 0, partitionId: 0, maxFailures: 1,
    signal: new AbortController().signal, run });
}

test('registered partition callbacks match remote actions', async (t) => {
  const worker = await SparkWorkerServer.start({ authToken: 'serialized-task-test-token' });
  const context = new RecordingContext(new SparkConf().setMaster('remote')
    .setExecutors([worker.url], 'serialized-task-test-token'));
  t.after(async () => { await context.stop(); await worker.close(); });
  const source = context.parallelize([3, 1, 2, 4], 2);
  let start = context.tasks.length;
  const indexed = source.filter(context.task(() => true)).zipWithIndex();
  assert.deepEqual(await indexed.collect(), [[3, 0n], [1, 1n], [2, 2n], [4, 3n]]);
  const countRows = context.tasks.slice(start).find(({ captures }) => captures?.summarize).fn;
  assert.deepEqual(await inTask(() => countRows(values(3, 1))), [2n]);
  assert.deepEqual(await inTask((task) => {
    // A driver can still send this callback to a worker without the fast path.
    Object.defineProperty(task, '_drainRows', { value: undefined });
    return countRows(values(3, 1));
  }), [2n]);
  start = context.tasks.length;
  assert.equal(await source.count(), 4n);
  const count = context.tasks.slice(start).find(({ captures }) => captures?.summarize).fn;
  assert.deepEqual(await inTask(() => count(values(3, 1))), [2n]);
  start = context.tasks.length;
  assert.deepEqual(await source.take(2), [3, 1]);
  assert.deepEqual(await inTask(() => collect(context.tasks[start].fn(values(3, 1, 2)))), [3, 1]);

  start = context.tasks.length;
  assert.equal((await source.takeSample(true, 3, 7)).length, 3);
  const selection = context.tasks.slice(start).find(({ captures }) => captures?.selectionsByPartition);
  const expected = selection.captures.selectionsByPartition[0].map(([index, draw]) => [draw, [3, 1][Number(index)]]);
  assert.deepEqual(await inTask(() => collect(selection.fn(0, values(3, 1)))), expected);

  const add = context.task((a, b) => a + b);
  start = context.tasks.length;
  assert.equal(await source.reduce(add), 10);
  const reduce = context.tasks[start].fn;
  assert.deepEqual(await inTask(() => reduce(values())), [{ hasValue: false }]);
  assert.deepEqual(await inTask(() => reduce(values(3, 1))), [{ hasValue: true, value: 4 }]);
  start = context.tasks.length;
  assert.equal(await source.aggregate(0, add, (a, b) => a + b), 10);
  assert.deepEqual(await inTask(() => context.tasks[start].fn(values(3, 1))), [4]);
});

test('range partitioning samples keys and orders remote partitions', async (t) => {
  const worker = await SparkWorkerServer.start({ authToken: 'range-sampling-test-token' });
  const context = new RecordingContext(new SparkConf().setMaster('remote')
    .setExecutors([worker.url], 'range-sampling-test-token'));
  t.after(async () => { await context.stop(); await worker.close(); });
  const rows = Array.from({ length: 300 }, (_, index) => [299 - index, index]);
  const compare = context.task((a, b) => a - b);
  const start = context.tasks.length;
  const sorted = await context.parallelizePairs(rows, 2).sortByKey(false, 2, compare).collect();
  assert.deepEqual(sorted, rows);
  const tasks = context.tasks.slice(start);
  const sample = tasks.find(({ captures }) => captures?.sampleSizePerPartition !== undefined);
  const [result] = await inTask(() => sample.fn(values(...rows)));
  assert.equal(result.count, rows.length);
  assert.equal(result.sample.length, sample.captures.sampleSizePerPartition);
  assert.deepEqual(await inTask(task => {
    Object.defineProperty(task, '_drainRows', { value: undefined });
    return sample.fn(values(...rows));
  }), [result]);
  await assert.rejects(inTask(() => sample.fn(values(42))), /key-value pairs/);
  const partitioner = tasks.find(({ captures }) => captures?.rangeBounds !== undefined);
  assert.equal(partitioner.fn(300, 2), 0);
  assert.equal(partitioner.fn(-1, 2), 1);
  await assert.rejects(context.parallelizePairs([42], 1).sortByKey(true, 2, compare).collect(),
    /sampling input must contain key-value pairs/);
});

test('SQL reductions still run on workers with only async iterators', async t => {
  const context = new RecordingContext(new SparkConf().setMaster('local[1]'));
  t.after(() => context.stop());
  const columns = [{ name: 'k', type: 'integer', nullable: false }];
  const source = rddTableProvider(context.parallelize([[1], [2], [1]], 1), columns);
  assert.equal(await source.countRows({}), 3n);
  const count = context.tasks.find(({ captures }) => captures?.columns).fn;
  const plan = { keys: [0], calls: [{ op: 'count', slot: null }] };
  const expected = await collect(source.aggregatePartitions({ columns }, plan));
  const reduce = context.tasks.find(({ captures }) => captures?.plan).fn;
  await collect(source.scan({ columns, partitionTopN: {
    capacity: 1, keys: [{ slot: 0, direction: 1, nullsFirst: true }],
  } }));
  const top = context.tasks.find(({ captures }) => captures?.projection).fn;
  await inTask(async task => {
    Object.defineProperty(task, '_filterRows', { value: undefined });
    Object.defineProperty(task, '_mapRowsUntil', { value: undefined });
    assert.deepEqual(await count(values([1], [2], [1])), [{ total: 3n }]);
    assert.deepEqual(await count(values([1], [null], [1])), [{ total: 1n, invalid: [null] }]);
    assert.deepEqual(await collect(reduce(values([1], [2], [1]))), expected);
    assert.deepEqual(await collect(reduce(values([1], [null], [1]))), [{ invalid: [null] }]);
    assert.deepEqual(await collect(top(values([1], [null], [2]))), [
      { row: [1], valid: true }, { row: [null], valid: false },
    ]);
    assert.deepEqual(await collect(top(values([1], [2]))), [
      { row: [1], valid: true }, { row: [2], valid: true },
    ]);
  });
});
