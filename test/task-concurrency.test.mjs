import assert from 'node:assert/strict';
import { setTimeout as delay, setImmediate as nextTurn } from 'node:timers/promises';
import test from 'node:test';

import { SparkConf, SparkContext, TaskContext } from '../dist/index.js';

test('nested shuffle stages share the context task limit', { timeout: 5000 }, async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[2]'));
  t.after(() => context.stop());
  let active = 0;
  let peak = 0;
  const visit = async (value) => {
    active += 1;
    peak = Math.max(peak, active);
    try { await delay(5); return value; }
    finally { active -= 1; }
  };
  const values = [0, 1, 2, 3, 4, 5, 6, 7];
  const left = context.parallelize(values, 8).map(visit).repartition(4);
  const right = context.parallelize(values, 8).map(visit).repartition(4);
  assert.deepEqual(await left.zip(right).collect(), [0, 4, 1, 5, 2, 6, 3, 7].map((value) => [value, value]));
  assert.equal(peak, 2);
});

test('concurrent jobs share the context task limit', { timeout: 5000 }, async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[2]'));
  t.after(() => context.stop());
  let active = 0;
  let peak = 0;
  const source = context.parallelize([0, 1, 2, 3], 4).map(async (value) => {
    active += 1;
    peak = Math.max(peak, active);
    try { await delay(5); return value; }
    finally { active -= 1; }
  });
  assert.deepEqual(await Promise.all([source.count(), source.count()]), [4n, 4n]);
  assert.equal(peak, 2);
});

test('zip evaluates its input iterators in task order', { timeout: 5000 }, async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[1]'));
  t.after(() => context.stop());
  let active = 0;
  let peak = 0;
  const visit = async (value) => {
    active += 1;
    peak = Math.max(peak, active);
    try { await delay(2); return value; }
    finally { active -= 1; }
  };
  const left = context.range(0, 4, 1, 2).map(visit).repartition(2);
  const right = context.range(0, 4, 1, 2).map(visit);
  assert.equal((await left.zip(right).collect()).length, 4);
  assert.equal(peak, 1);
});

test('a task can await a nested job with one task slot', { timeout: 5000 }, async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[1]'));
  t.after(() => context.stop());
  const inner = context.parallelize([2, 3], 2);
  const outer = context.parallelize([1, 2], 2).map(async (value) => {
    const task = TaskContext.get();
    const count = await inner.count();
    assert.equal(TaskContext.get(), task);
    return value + Number(count);
  });
  assert.deepEqual(await outer.collect(), [3, 4]);
});

test('shared shuffle and cache branches can use the same task slot', { timeout: 5000 }, async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[1]'));
  t.after(() => context.stop());
  const first = context.range(0, 8, 1, 4).repartition(2);
  const second = first.map((value) => value * 2).repartition(2);
  for (const source of [first, second, second.cache()]) {
    const pairs = await source.zip(source).collect();
    assert.equal(pairs.length, 8);
    assert(pairs.every(([left, right]) => left === right));
  }
});

test('cancelled queued jobs release their place', { timeout: 5000 }, async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[1]'));
  t.after(() => context.stop());
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  const first = context.parallelize([1], 1).map(async (value) => {
    started.resolve();
    await release.promise;
    return value;
  }).collect();
  await started.promise;
  const controller = new AbortController();
  const cancelled = assert.rejects(context.parallelize([2], 1).count({ signal: controller.signal }),
    /cancelled queued job/);
  await nextTurn();
  controller.abort(new Error('cancelled queued job'));
  await cancelled;
  release.resolve();
  assert.deepEqual(await first, [1]);
  assert.equal(await context.parallelize([3], 1).count(), 1n);
});

test('cancelling a nested shuffle releases its task slots', { timeout: 5000 }, async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[2]'));
  t.after(() => context.stop());
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  const controller = new AbortController();
  const source = context.range(0, 8, 1, 4).map(async (value) => {
    started.resolve();
    await release.promise;
    return value;
  }).repartition(2);
  const cancelled = assert.rejects(source.zip(source).collect({ signal: controller.signal }),
    /cancelled shuffle/);
  await started.promise;
  controller.abort(new Error('cancelled shuffle'));
  await cancelled;
  release.resolve();
  assert.equal(await context.range(0, 3, 1, 3).count(), 3n);
});
