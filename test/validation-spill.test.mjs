import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { serialize } from 'node:v8';
import { SparkConf, SparkContext } from '../dist/index.js';
import { SparkSession } from '../dist/sql.js';
import { executeRemotePlan } from '../dist/remote.js';
import { parseMemoryLimitBytes } from '../dist/memory.js';
import { boundedCount } from '../dist/partial-result.js';
import { ShuffleBlockStore } from '../dist/shuffle-store.js';
import { TaskScheduler } from '../dist/execution.js';
import { defaultPartition } from '../dist/index.js';
import { setImmediate as nextTurn } from 'node:timers/promises';

test('configuration and numeric limits validate their inputs', async (t) => {
  assert.equal(parseMemoryLimitBytes(undefined), undefined);
  assert.equal(parseMemoryLimitBytes('1.5MiB'), 1.5 * 1024 ** 2);
  assert.throws(() => parseMemoryLimitBytes('0'), /positive safe/);
  assert.throws(() => parseMemoryLimitBytes('9007199254740992'), /positive safe/);
  assert.throws(() => new SparkContext(new SparkConf().set('spark.executor.allowInsecureHttp', 'yes')),
    /true or false/);
  assert.equal(new SparkConf({ allowInsecureHttp: true }).get('spark.executor.allowInsecureHttp'), 'true');
  for (const key of [null, undefined, true, false, 1.5, NaN, 123n, Symbol('key'), () => 1]) {
    const partition = defaultPartition(key, 7);
    assert(partition >= 0 && partition < 7);
  }
  assert.throws(() => new TaskScheduler(0), /parallelism/);
  const context = new SparkContext(new SparkConf({ master: 'local[1]' }));
  t.after(() => context.stop());
  await assert.rejects(context.withJobMetrics(null), /requires an operation/);
  await assert.rejects(context.iteratePartitionBatches(context.parallelize([1]), {}, -1).next(), /Record limit/);
  await assert.rejects(context.parallelize([Infinity], 1).histogram(2), /finite values/);
  const grouped = await context.parallelize(['a', 'a', 'b'], 1).countByValueApprox(5000);
  assert.equal((await grouped.getFinalValue()).get('a').mean, 2);
  const extreme = boundedCount(2_000_000n, 1, 2, 0.999);
  assert(extreme.low < extreme.mean && extreme.high > extreme.mean);
});

test('nested task slots release a queued resumption when the parent closes', async () => {
  const scheduler = new TaskScheduler(1);
  const signal = new AbortController().signal;
  const entered = Promise.withResolvers();
  const childReady = Promise.withResolvers();
  const childDone = Promise.withResolvers();
  const closeParent = Promise.withResolvers();
  const resume = Promise.withResolvers();
  let waiting;
  const parent = scheduler.run(signal, async () => {
    waiting = scheduler.wait(resume.promise, Symbol('another task'));
    entered.resolve();
    await closeParent.promise;
  });
  await entered.promise;
  const child = scheduler.run(signal, async () => {
    childReady.resolve();
    await childDone.promise;
  });
  await childReady.promise;
  resume.resolve();
  await nextTurn();
  closeParent.resolve();
  await parent;
  await waiting;
  childDone.resolve();
  await child;
  await scheduler.whenIdle();
});

test('DataFrame validates each supported value type', async (t) => {
  const session = new SparkSession();
  t.after(() => session.stop());
  for (const type of ['boolean', 'string', 'integer', 'bigint', 'double', 'timestamp', 'timestamptz', 'date']) {
    const frame = session.createDataFrame(session.sparkContext.parallelize([['invalid value']], 1),
      [{ name: 'value', type }]);
    if (type === 'string') assert.deepEqual(await frame.collect(), [['invalid value']]);
    else await assert.rejects(frame.collect(), /does not match/);
  }
  const bigint = session.createDataFrame(session.sparkContext.parallelize([[1n << 64n]], 1),
    [{ name: 'value', type: 'bigint' }]);
  await assert.rejects(bigint.collect(), /does not match/);
});

test('local shuffles reject keys and values that would lose their class on disk', async (t) => {
  class Sku {
    #id;
    constructor(id) { this.#id = id; }
    get id() { return this.#id; }
  }
  class Bytes extends Uint8Array {}
  const error = { code: 'UNSUPPORTED_OPERATION' };
  for (const spill of [false, true]) {
    const conf = new SparkConf().setMaster('local[1]');
    if (spill) { conf.set('spark.memory.limit', '1k'); }
    const context = new SparkContext(conf);
    t.after(() => context.stop());
    // Serializing these keys as plain objects would collapse both into {}.
    const keys = context.parallelizePairs([[new Sku(10), 2], [new Sku(20), 3]], 1);
    await assert.rejects(keys.reduceByKey((a, b) => a + b).collect(), error);
    await assert.rejects(keys.groupByKey().collect(), error);
    await assert.rejects(keys.sortByKey().collect(), error);
    const values = context.parallelizePairs([[1, new Map([['sku', new Sku(10)]])]], 1);
    await assert.rejects(values.reduceByKey(a => a).collect(), error);
    await assert.rejects(values.groupByKey().collect(), error);
    await assert.rejects(values.sortByKey().collect(), error);
    const plain = context.parallelizePairs([[1, 2]], 1);
    await assert.rejects(plain.combineByKey(n => new Bytes(n), a => a, a => a).collect(), error);
  }
});

test('local shuffle spill reports missing or damaged blocks', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-invalid-spill-'));
  const context = new SparkContext(new SparkConf({ master: 'local[1]' })
    .set('spark.memory.limit', '1KiB').set('spark.local.dir', directory));
  t.after(async () => { await context.stop(); await rm(directory, { recursive: true, force: true }); });
  const pairs = context.parallelizePairs([['a', 1], ['b', 2]], 1);
  const combine = () => pairs.combineByKey((n) => n, (a, b) => a + b, (a, b) => a + b, 1).collect();
  const readPart = ShuffleBlockStore.prototype.readPart;
  const readFrames = ShuffleBlockStore.prototype.readFramedParts;
  try {
    for (const [bytes, message] of [
      [undefined, /missing/], [Buffer.from([255]), /spill block is invalid/],
      [serialize('bad'), /invalid entries/],
    ]) {
      ShuffleBlockStore.prototype.readPart = async () => bytes;
      await assert.rejects(combine(), message);
    }
    ShuffleBlockStore.prototype.readPart = readPart;
    for (const bytes of [Buffer.from([255]), serialize('bad')]) {
      ShuffleBlockStore.prototype.readFramedParts = async function* () { yield bytes; };
      await assert.rejects(pairs.sortByKey(true, 1).collect(), /Sort shuffle spill record is invalid/);
    }
  } finally {
    ShuffleBlockStore.prototype.readPart = readPart;
    ShuffleBlockStore.prototype.readFramedParts = readFrames;
  }
  const bad = context.parallelize(['bad'], 1).mapToPair((value) => value);
  await assert.rejects(bad.sortByKey(true, 1).collect(), /key-value pairs/);
  await assert.rejects(context.parallelizePairs([['a', () => 1]], 1).sortByKey(true, 1).collect(),
    /serialized for disk spilling/);
  let reads = 0;
  const unstable = { get value() { if (++reads > 1) throw new Error('changed'); return 1; } };
  await assert.rejects(context.parallelizePairs([['a', unstable]], 1).sortByKey(true, 1).collect(),
    /sortByKey pair cannot be serialized/);
  const mixed = context.parallelizePairs([
    [null, true], [undefined, 2n], [1, 'text'], ['x', { value: 1 }],
  ], 1);
  assert.equal((await mixed.sortByKey(true, 1).collect()).length, 4);
});

test('worker plan execution validates and reads remote spill records', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-remote-spill-errors-'));
  const store = await ShuffleBlockStore.create(directory);
  t.after(async () => { await store.close(); await rm(directory, { recursive: true, force: true }); });
  const signal = new AbortController().signal;
  const run = async (values, memoryLimitBytes) => {
    const plan = { source: { kind: 'parallelized', partitions: [values] },
      operations: [{ kind: 'sortByKey', ascending: true, memoryLimitBytes }] };
    const rows = await executeRemotePlan(plan, 0, 0, signal, undefined, undefined,
      { store, contextId: 'context' });
    const result = [];
    for await (const row of rows) result.push(row);
    return result;
  };
  await assert.rejects(run([['a', 1]], 0), /memory limit/);
  await assert.rejects(run(['bad'], 10), /key-value pairs/);
  await assert.rejects(run([['a', () => 1]], 10), /serialized for spilling/);
  let reads = 0;
  const unstable = { get value() { if (++reads > 1) throw new Error('changed'); return 1; } };
  await assert.rejects(run([['a', unstable]], 1), /sort pair cannot be serialized/);
  assert.deepEqual(await run([['a', 'x'.repeat(100)]], 10), [['a', 'x'.repeat(100)]]);
  const readFrames = store.readFramedParts;
  try {
    for (const bytes of [Buffer.from([255]), serialize('bad')]) {
      store.readFramedParts = async function* () { yield bytes; };
      await assert.rejects(run([['a', 1]], 1), /Remote sort spill record is invalid/);
    }
  } finally {
    store.readFramedParts = readFrames;
  }
  const plan = { source: { kind: 'shuffle', contextId: 'c', shuffleId: 's',
    reducePartitionId: 0, numPartitions: 1, mapOutputs: [] }, operations: [] };
  await assert.rejects(executeRemotePlan(plan, 0, 0, signal, undefined, async () => 42), /iterable of records/);
});
