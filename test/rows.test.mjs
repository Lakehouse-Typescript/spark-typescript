import assert from 'node:assert/strict';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

import { SparkConf, SparkContext } from '../dist/index.js';
import {
  arrayRows, concatenatedRows, deferredRows, drainRows, emptyRows, filterRows, flatMapRows,
  mapRows, rowsOf, RowStream, zipRows,
} from '../dist/rows.js';

const { signal } = new AbortController();
const collect = (rows) => Array.fromAsync(new RowStream(rows));

/** Counts how many rows are read and whether the source is closed. */
function source(values, { wait = false, returnError } = {}) {
  const state = { read: 0, closed: 0 };
  return [state, {
    next() {
      const step = state.read < values.length
        ? { done: false, value: values[state.read++] }
        : { done: true, value: undefined };
      return wait ? Promise.resolve(step) : step;
    },
    return() {
      state.closed += 1;
      if (returnError !== undefined) throw returnError;
    },
  }];
}

const later = (callback) => async (...values) => {
  await null;
  return callback(...values);
};

test('row operators agree for direct and asynchronous steps', async () => {
  const values = [1, 2, 3, 4, 5, 6];
  const isEven = (value) => value % 2 === 0;
  const twice = (value) => [value, value * 10];
  for (const wait of [false, true]) {
    for (const wrap of [(callback) => callback, later]) {
      const rows = () => source(values, { wait })[1];
      assert.deepEqual(await collect(mapRows(rows(), wrap((value) => value + 1))), [2, 3, 4, 5, 6, 7]);
      assert.deepEqual(await collect(filterRows(rows(), wrap(isEven), signal)), [2, 4, 6]);
      assert.deepEqual(await collect(flatMapRows(rows(), wrap(twice), signal)), values.flatMap(twice));
      assert.deepEqual(await collect(flatMapRows(rows(), wrap(async function* (value) {
        if (isEven(value)) yield* twice(value);
      }), signal)), [2, 20, 4, 40, 6, 60]);
      assert.deepEqual(await collect(concatenatedRows(3, (index) => index === 1 ? emptyRows() : rows())),
        [...values, ...values]);
      assert.deepEqual(await collect(deferredRows(wrap(() => rows()))), values);
    }
  }
  // Mappers may change between direct values and promises.
  assert.deepEqual(await collect(filterRows(mapRows(arrayRows(values), (value) =>
    value % 3 === 0 ? Promise.resolve(value) : value), (value) =>
    value % 2 === 0 ? Promise.resolve(value > 2) : value > 2, signal)), [3, 4, 5, 6]);
});

test('zip only waits for asynchronous rows and reads the left input first', async () => {
  const order = [];
  const left = mapRows(arrayRows([1, 2, 3]), (value) => {
    const read = () => { order.push(value); return value; };
    return value === 2 ? Promise.resolve().then(read) : read();
  });
  const right = mapRows(arrayRows(['a', 'b', 'c']), (value) => {
    order.push(value);
    return value === 'c' ? Promise.resolve(value) : value;
  });
  const rows = zipRows(left, right, signal, 0);
  assert.deepEqual(rows.next(), { done: false, value: [1, 'a'] });
  assert.deepEqual(order, [1, 'a']);
  assert.deepEqual(await collect(rows), [[2, 'b'], [3, 'c']]);
  assert.deepEqual(order, [1, 'a', 2, 'b', 3, 'c']);
});

test('zip closes both inputs on early return and preserves partition errors', async () => {
  const [a, left] = source([1, 2], { returnError: new Error('cleanup') });
  const [b, right] = source([3, 4], { wait: true });
  const stream = new RowStream(zipRows(left, right, signal, 0));
  assert.deepEqual(await stream.next(), { done: false, value: [1, 3] });
  await stream.return();
  assert.deepEqual(a, { read: 1, closed: 1 });
  assert.deepEqual(b, { read: 1, closed: 1 });

  for (const longerLeft of [false, true]) {
    const [state, longer] = source([1], { wait: true, returnError: new Error('cleanup') });
    const inputs = longerLeft ? [longer, emptyRows()] : [emptyRows(), longer];
    await assert.rejects(collect(zipRows(...inputs, signal, 5)), {
      code: 'INVALID_ARGUMENT', message: 'zip() partition 5 has unequal row counts',
    });
    assert.equal(state.closed, 1);
  }
});

test('zip stops before reading the right input if cancelled during a left read', async () => {
  const controller = new AbortController();
  const [a, left] = source([1], { wait: true });
  const [b, right] = source([2]);
  const pending = new RowStream(zipRows(left, right, controller.signal, 0)).next();
  controller.abort(new Error('cancel zip'));
  await assert.rejects(pending, /cancel zip/);
  assert.deepEqual(a, { read: 1, closed: 1 });
  assert.deepEqual(b, { read: 0, closed: 1 });
});

test('sources accept iterables, promises as rows and nothing else', async () => {
  assert.deepEqual(await collect(rowsOf(new Set([1, Promise.resolve(2)]))), [1, 2]);
  assert.deepEqual(await collect(rowsOf('ab')), ['a', 'b']);
  assert.deepEqual(await collect(arrayRows([Promise.resolve(1), 2], signal)), [1, 2]);
  assert.deepEqual(await collect(rowsOf((async function* () { yield 1; })())), [1]);
  assert.throws(() => rowsOf(5), /Expected an iterable of rows, received number/);
  assert.throws(() => rowsOf(null), /received null/);
  assert.throws(() => rowsOf({}), /received \[object Object\]/);
});

test('rows are pulled one at a time and sources close once', async () => {
  const [state, rows] = source([1, 2, 3, 4]);
  const stream = new RowStream(filterRows(mapRows(rows, (value) => value * 2), (value) => value > 2, signal));
  assert.equal(state.read, 0);
  assert.deepEqual(await stream.next(), { done: false, value: 4 });
  assert.equal(state.read, 2);
  await stream.return();
  await stream.return();
  assert.deepEqual(state, { read: 2, closed: 1 });
  assert.deepEqual(await stream.next(), { done: true, value: undefined });

  const [finished, all] = source([1]);
  assert.deepEqual(await collect(all), [1]);
  assert.equal(finished.closed, 0, 'an exhausted source has nothing to close');
});

test('errors close every source and are not replaced by cleanup errors', async () => {
  for (const wait of [false, true]) {
    const [outer, outerRows] = source([1, 2], { wait, returnError: new Error('cleanup') });
    const [inner, innerRows] = source([1, 2], { wait });
    const rows = mapRows(flatMapRows(outerRows, () => new RowStream(innerRows), signal), () => {
      throw new Error('mapper');
    });
    await assert.rejects(collect(rows), /mapper/);
    assert.deepEqual([outer.closed, inner.closed], [1, 1]);
  }
});

test('concurrent requests are answered in order', async () => {
  const waits = [20, 1, 10];
  const stream = new RowStream(mapRows(arrayRows(waits), async (wait) => {
    await delay(wait);
    return wait;
  }));
  const steps = [stream.next(), stream.next(), stream.return(), stream.next()];
  assert.deepEqual((await Promise.all(steps)).map(({ value }) => value), [20, 1, undefined, undefined]);
});

test('a source that opens after its consumer has gone is closed', async () => {
  const [state, rows] = source([1]);
  const opening = Promise.withResolvers();
  const deferred = deferredRows(() => opening.promise);
  const step = deferred.next();
  deferred.return();
  opening.resolve(rows);
  assert.equal((await step).done, true);
  assert.deepEqual(state, { read: 0, closed: 1 });

  const [late, lateRows] = source([1]);
  const mapping = Promise.withResolvers();
  const expanded = flatMapRows(arrayRows([0]), () => mapping.promise, signal);
  const pending = expanded.next();
  await expanded.return();
  mapping.resolve(new RowStream(lateRows));
  assert.equal((await pending).done, true);
  assert.equal(late.closed, 1);
});

test('draining gives timers a turn and stops soon after cancellation', async () => {
  const controller = new AbortController();
  const [state, rows] = source({ length: Infinity });
  setTimeout(() => controller.abort(new Error('enough')), 30);
  let visited = 0;
  await assert.rejects(
    drainRows(new RowStream(rows), controller.signal, () => { visited += 1; }), /enough/,
  );
  assert.ok(visited > 100);
  assert.equal(state.closed, 1);
});

test('user iterators inside a pipeline are released when an action stops early', async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[2]'));
  t.after(() => context.stop());
  let released = 0;
  const rows = context.parallelize([1, 2, 3], 1).mapPartitions(async function* (values) {
    try {
      for await (const value of values) yield value;
    } finally {
      released += 1;
    }
  });
  assert.deepEqual(await rows.map((value) => value + 1).take(1), [2]);
  await assert.rejects(rows.map(() => { throw new Error('stop'); }).collect(), /stop/);
  for await (const value of rows.toLocalIterator()) {
    assert.equal(value, 1);
    break;
  }
  assert.equal(released, 3);
});

test('errors thrown while a source is read or closed become rejections', async () => {
  const failing = new RowStream({
    next() { throw new Error('read failed'); },
    return() {},
  });
  await assert.rejects(failing.next(), /read failed/);
  assert.deepEqual(await failing.next(), { done: true, value: undefined });

  const closeError = new Error('close failed');
  const [, rows] = source([1, 2], { returnError: closeError });
  const stream = new RowStream(rows);
  assert.deepEqual(await stream.next(), { done: false, value: 1 });
  await assert.rejects(stream.return(), closeError);
});

test('operators without output give timers a turn and can be cancelled', async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[1]'));
  t.after(() => context.stop());
  const endless = context.parallelize([0], 1).mapPartitions(function* () {
    for (let value = 0; ; value += 1) yield value;
  });
  for (const rows of [
    endless.filter(() => false), endless.filter(async () => false),
    endless.flatMap(() => []), endless.flatMap(async () => []),
  ]) {
    await assert.rejects(rows.count({ signal: AbortSignal.timeout(30) }), { name: 'TimeoutError' });
  }
  await assert.rejects(
    endless.mapToPair((value) => [value + 1, value]).lookup(0, { signal: AbortSignal.timeout(30) }),
    { name: 'TimeoutError' },
  );
});

test('a cancelled partition callback sees an error instead of the end of its input', async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[2]'));
  t.after(() => context.stop());
  for (const run of [(rows, options) => rows.take(1, options), (rows, options) => rows.collect(options)]) {
    const controller = new AbortController();
    const outcome = Promise.withResolvers();
    const rows = context.parallelize([1, 2, 3, 4], 1).mapPartitions(async (values) => {
      let seen = 0;
      try {
        for await (const _value of values) {
          seen += 1;
          if (seen === 2) controller.abort(new Error('cancelled'));
          await delay(1);
        }
        outcome.resolve(`complete after ${seen}`);
      } catch (error) {
        outcome.resolve(error.message);
      }
      return [seen];
    });
    await assert.rejects(run(rows, { signal: controller.signal }), /cancelled/);
    assert.equal(await outcome.promise, 'cancelled');
  }
});

test('partition callbacks release partially read inputs when their output ends', async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[1]'));
  t.after(() => context.stop());
  let closed = 0;
  const rows = context.range(0, 1).mapPartitions(function* () {
    try { yield 1; yield 2; }
    finally { closed++; }
  });
  const first = async values => (await values[Symbol.asyncIterator]().next()).value;
  assert.deepEqual(await rows.mapPartitions(async input => [await first(input)]).collect(), [1]);
  assert.equal(closed, 1);
  assert.deepEqual(await rows.zipPartitions(rows, async (left, right) =>
    [await first(left), await first(right)]).collect(), [1, 1]);
  assert.equal(closed, 3);
  await rows.foreachPartition(first);
  assert.equal(closed, 4);
  await assert.rejects(context.runJob(rows, async (_, values) => {
    await first(values);
    throw new Error('failed action');
  }), /failed action/);
  assert.equal(closed, 5);
});

test('cartesian streams the first pair and replays the right rows for later groups', async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[1]'));
  t.after(() => context.stop());
  let reads = 0;
  let closed = 0;
  const right = context.range(0, 1).mapPartitions(function* () {
    try {
      for (const value of [1, 2]) {
        reads++;
        yield value;
      }
    } finally { closed++; }
  });
  const left = context.parallelize(['a', 'b'], 1);
  const pairs = left.cartesian(right);
  assert.deepEqual(await pairs.take(1), [['a', 1]]);
  assert.equal(reads, 1);
  assert.equal(closed, 1);
  assert.deepEqual(await pairs.collect(), [['a', 1], ['a', 2], ['b', 1], ['b', 2]]);
  assert.equal(reads, 3);
  assert.equal(closed, 2);
  assert.deepEqual(await context.emptyRDD(1).cartesian(right).collect(), []);
  assert.equal(reads, 3);
});

test('bounded cartesian reads stop before an unused right tail with multiple left partitions', async t => {
  const context = new SparkContext(new SparkConf().setMaster('local[2]').set('spark.task.maxFailures', '1'));
  t.after(() => context.stop());
  const left = context.range(0, 8, 1, 4);
  let reads = 0;
  let closed = 0;
  const right = context.range(0, 1, 1, 1).mapPartitions(async function* () {
    try {
      for (const value of ['a', 'b', 'c']) {
        reads++;
        yield value;
      }
      throw new Error('unused tail');
    } finally { closed++; }
  });
  const pairs = left.cartesian(right);
  assert.deepEqual(await pairs.first(), [0, 'a']);
  assert.equal(reads, 1);
  assert.equal(closed, 1);
  assert.deepEqual(await pairs.filter(([, v]) => v !== 'a').take(2), [[0, 'b'], [0, 'c']]);
  assert.equal(reads, 4);
  assert.equal(closed, 2);
  assert.deepEqual(await context.emptyRDD(3).cartesian(right).take(1), []);
  assert.equal(reads, 4);
  await assert.rejects(pairs.take(4), /unused tail/);
  assert.equal(closed, 3);
});

test('cartesian reuses right rows across left partitions on full reads', async t => {
  const context = new SparkContext(new SparkConf().setMaster('local[2]'));
  t.after(() => context.stop());
  let reads = 0;
  const right = context.range(0, 3, 1, 1).map(value => { reads++; return value; });
  const pairs = context.range(0, 3, 1, 3).cartesian(right);
  const expected = [0, 1, 2].flatMap(a => [0, 1, 2].map(b => [a, b]));
  assert.deepEqual(await pairs.collect(), expected);
  assert.equal(reads, 3);
  assert.deepEqual(await pairs.take(10), expected);
  assert.equal(reads, 6);
});

test('partition inputs close even when the output iterator fails to close', async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[1]'));
  t.after(() => context.stop());
  let closed = false;
  const rows = context.range(0, 1).mapPartitions(function* () {
    try { yield 1; yield 2; }
    finally { closed = true; }
  });
  const result = rows.mapPartitions(async function* (input) {
    try { yield (await input.next()).value; }
    finally { throw new Error('output cleanup'); }
  });
  await assert.rejects(result.take(1), /output cleanup/);
  assert.equal(closed, true);
});

test('an action does not wait for input that its callback gave up on', { timeout: 5_000 }, async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[1]'));
  t.after(() => context.stop());
  const rows = context.parallelize([1], 1).map(() => new Promise(() => {}))
    .mapPartitions(async function* (values) {
      yield await Promise.race([values[Symbol.asyncIterator]().next(), delay(5, 'fallback')]);
      yield 'more';
    });
  assert.deepEqual(await rows.take(1), ['fallback']);
  assert.deepEqual(await rows.collect(), ['fallback', 'more']);
});

test('callbacks may return thenables and iterators may yield promises', async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[1]'));
  t.after(() => context.stop());
  const thenable = (value) => ({ then(resolve) { resolve(value); } });
  const numbers = context.parallelize([1, 2], 1);
  assert.deepEqual(await numbers.map((value) => thenable(value * 2)).collect(), [2, 4]);
  assert.deepEqual(await numbers.filter((value) => thenable(value > 1)).collect(), [2]);
  assert.deepEqual(await numbers.mapPartitions(() => thenable([7])).collect(), [7]);
  assert.equal(await numbers.reduce((left, right) => thenable(left + right)), 3);
  const custom = { [Symbol.asyncIterator]() {
    let next = 0;
    return { next: async () => ({ done: next === 2, value: Promise.resolve(next++) }) };
  } };
  assert.deepEqual(await numbers.mapPartitions(() => custom).collect(), [0, 1]);
  class Reversed extends Array {
    * [Symbol.iterator]() { for (let index = this.length; index > 0; index -= 1) yield this[index - 1]; }
  }
  assert.deepEqual(await numbers.mapPartitions(() => Reversed.from([1, 2, 3])).collect(), [3, 2, 1]);
});

test('a generator that cancels its own action is closed', async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local[1]'));
  t.after(() => context.stop());
  for (const action of ['take', 'collect']) {
    const controller = new AbortController();
    const closed = Promise.withResolvers();
    const rows = context.parallelize([1], 1).mapPartitions(function* () {
      try {
        controller.abort(new Error('enough'));
        yield 1;
        yield 2;
      } finally {
        closed.resolve();
      }
    });
    const options = { signal: controller.signal };
    await assert.rejects(action === 'take' ? rows.take(2, options) : rows.collect(options), /enough/);
    await closed.promise;
  }
});

test('flatMap switches between arrays, promised elements and custom iterators', async () => {
  const custom = [0];
  custom[Symbol.iterator] = function* () { yield 4; };
  const inputs = [[1, Promise.resolve(2)], [], new Set([3]), custom, [5], Promise.resolve([6])];
  const rows = flatMapRows(arrayRows(inputs), (items) => items, signal);
  assert.deepEqual(await collect(rows), [1, 2, 3, 4, 5, 6]);
});
