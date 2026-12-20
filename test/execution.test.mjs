import assert from 'node:assert/strict';
import test from 'node:test';

import { DoubleAccumulator, LongAccumulator } from '../dist/accumulator.js';
import {
  collectAsync, EvaluationContext, executeTaskWithRetries, iterate, nextWithSignal,
  TaskContext, waitWithSignal,
} from '../dist/execution.js';
import { buildJobPlan, runTasks } from '../dist/scheduler.js';

async function collect(values) {
  const result = [];
  for await (const value of values) result.push(value);
  return result;
}

test('accumulators commit successful attempts and discard failed ones', async () => {
  const long = new LongAccumulator('long');
  const double = new DoubleAccumulator('double');
  assert(long.isZero() && double.isZero());
  assert(Number.isNaN(long.avg()) && Number.isNaN(double.avg()));
  assert.throws(() => new LongAccumulator(' '), /name/);
  assert.throws(() => new DoubleAccumulator(' '), /name/);
  assert.throws(() => long.add(0.5), /safe integers/);
  assert.throws(() => double.add('1'), /numbers/);
  long.add(2);
  double.add(0.5);
  assert.equal(long.value(), 2n);
  assert.equal(double.value(), 0.5);
  assert.throws(() => TaskContext.get(), /inside a task/);
  assert.throws(() => TaskContext._create(Symbol(), {}), /created by Spark/);
  assert.throws(() => new TaskContext(Symbol(), {}), /created by Spark/);
  const signal = new AbortController().signal;
  const result = await executeTaskWithRetries({
    jobId: 1, stageId: 2, partitionId: 3, maxFailures: 2, signal,
    run(task) {
      assert.equal(TaskContext.get(), task);
      assert.equal(task.isInterrupted(), false);
      long.add(4n);
      long.add(2);
      double.add(1.5);
      double.add(0.5);
      assert.equal(long.sum(), 6n);
      assert.equal(long.count(), 2n);
      assert.equal(double.sum(), 2);
      assert.equal(double.count(), 2n);
      assert.throws(() => long.reset(), /outside a task/);
      assert.throws(() => double.reset(), /outside a task/);
      if (task.attemptNumber === 0) throw new Error('retry');
      return task.partitionId;
    },
  });
  assert.equal(result, 3);
  assert.equal(long.sum(), 8n);
  assert.equal(long.count(), 3n);
  assert.equal(long.avg(), 8 / 3);
  assert.equal(double.sum(), 2.5);
  assert.equal(double.count(), 3n);
  assert.equal(double.avg(), 2.5 / 3);
  long.reset();
  double.reset();
  assert(long.isZero() && double.isZero());
});

test('iterators honor cancellation and close their inputs', async () => {
  assert.deepEqual(await collect(iterate([1, 2])), [1, 2]);
  assert.deepEqual(await collect(iterate((async function* () { yield 3; })())), [3]);
  assert.deepEqual(await collectAsync(iterate([1, 2])), [1, 2]);
  assert.deepEqual(await nextWithSignal(iterate([4])), { value: 4, done: false });
  const error = new Error('cancelled');
  const controller = new AbortController();
  let closed = false;
  const source = {
    [Symbol.asyncIterator]() { return this; },
    next() { controller.abort(error); return new Promise(() => {}); },
    return() { closed = true; return Promise.resolve({ done: true }); },
  };
  await assert.rejects(collectAsync(source, controller.signal), (value) => value === error);
  assert.equal(closed, true);
  await assert.rejects(waitWithSignal(Promise.resolve(1), controller.signal), (value) => value === error);
  assert.throws(() => nextWithSignal(source, controller.signal), (value) => value === error);
  let returned = false;
  const failing = {
    [Symbol.asyncIterator]() { return this; },
    next() { return Promise.reject(error); },
    async return() { returned = true; return { done: true }; },
  };
  await assert.rejects(collectAsync(failing), (value) => value === error);
  assert.equal(returned, true);
});

test('shared evaluation retries failures and runs cleanup once', async () => {
  const controller = new AbortController();
  const evaluation = new EvaluationContext({}, 1, controller.signal, {
    parallelism: 2, maxFailures: 2, onTaskFailure() {},
  });
  let attempts = 0;
  const create = async () => { if (++attempts === 1) throw new Error('retry'); return 42; };
  await assert.rejects(evaluation.getOrCreate('key', create), /retry/);
  const first = evaluation.getOrCreate('key', create);
  assert.equal(evaluation.getOrCreate('key', create), first);
  assert.equal(await first, 42);
  assert.equal(evaluation.stageIdFor(1), undefined);
  let cleaned = 0;
  evaluation.registerCleanup('key', () => { cleaned += 1; });
  evaluation.registerCleanup('key', () => { cleaned += 10; });
  evaluation.registerCleanup('error', () => { throw new Error('cleanup'); });
  const cleanup = evaluation.cleanup();
  evaluation.registerCleanup('late', () => { cleaned += 100; });
  assert.equal(evaluation.cleanup(), cleanup);
  await cleanup;
  assert.equal(cleaned, 1);
});

test('scheduler preserves task order and rejects cyclic shuffle lineage', async () => {
  const signal = new AbortController().signal;
  const tasks = [2, 1, 0].map((partitionId) => ({
    partitionId, stageId: 7,
    async run(task) { return [task.partitionId, task.stageId]; },
  }));
  assert.deepEqual(await runTasks({
    sparkContext: {}, jobId: 1, parallelism: 2, tasks, signal,
  }), [[2, 7], [1, 7], [0, 7]]);
  const failure = new Error('cancelled');
  await assert.rejects(runTasks({
    sparkContext: {}, jobId: 1, parallelism: 1, tasks: [], signal: AbortSignal.abort(failure),
  }), (error) => error === failure);
  const root = { id: 1, numPartitions: 1, dependencies: [] };
  const parent = { id: 2, numPartitions: 2, dependencies: [] };
  root.dependencies.push({ kind: 'shuffle', rdd: parent }, { kind: 'shuffle', rdd: parent });
  assert.equal(buildJobPlan(root).stages.length, 2);
  parent.dependencies.push({ kind: 'shuffle', rdd: root });
  assert.throws(() => buildJobPlan(root), /cycle/);
});
