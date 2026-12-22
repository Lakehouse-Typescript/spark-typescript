import assert from 'node:assert/strict';
import { execFile, spawnSync } from 'node:child_process';
import { mkdtemp, mkdir, readdir, readFile, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay, setImmediate as nextTurn } from 'node:timers/promises';
import test from 'node:test';
import { promisify } from 'node:util';
import { serialize, deserialize } from 'node:v8';

import { defaultPartition, SparkConf, SparkContext, SparkWorkerServer } from '../dist/index.js';
import { SparkSession } from '../dist/sql.js';
import { SparkKeyMap } from '../dist/key-map.js';
import { compareValues } from '../dist/ordering.js';
import { pipePartition } from '../dist/pipe.js';
import { ShuffleBlockStore } from '../dist/shuffle-store.js';

const token = 'review-regression-test-token';

async function directory(t) {
  const path = await mkdtemp(join(tmpdir(), 'spark-regression-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  return path;
}

for (const remote of [false, true]) {
  test(`composite keys compare and join in ${remote ? 'remote' : 'local'} execution`, async (t) => {
    const worker = remote ? await SparkWorkerServer.start({ authToken: token }) : undefined;
    const conf = new SparkConf().setMaster(remote ? 'remote' : 'local[3]');
    if (worker) conf.setExecutors([worker.url], token);
    const context = new SparkContext(conf);
    t.after(async () => { await context.stop(); await worker?.close(); });

    const split = context.task((line) => {
      const [sku, region] = line.split(',');
      return [[sku, region], 1];
    });
    const left = context.parallelize(['apple,EU,€', 'pear,US,€'], 2).mapToPair(split);
    const right = context.parallelizePairs([[['apple', 'EU'], 2], [['pear', 'US'], 3]], 2);
    assert.deepEqual((await left.join(right, 3).collect()).toSorted((a, b) =>
      a[0][0].localeCompare(b[0][0])), [
      [['apple', 'EU'], [1, 2]], [['pear', 'US'], [1, 3]],
    ]);

    const keys = [[10, 'b'], [2, 'a'], [9, 'c'], [1, 'd']];
    assert.deepEqual(await context.parallelize(keys, 3)
      .sortBy(context.task((key) => key), true, 3).collect(),
    [[1, 'd'], [2, 'a'], [9, 'c'], [10, 'b']]);
    assert.deepEqual(await context.parallelize(keys, 2).takeOrdered(2), [[1, 'd'], [2, 'a']]);
    assert.deepEqual(await context.parallelize(keys, 2).top(2), [[10, 'b'], [9, 'c']]);
    assert.deepEqual(await context.parallelize(keys, 2).min(), [1, 'd']);
    assert.deepEqual(await context.parallelize(keys, 2).max(), [10, 'b']);

    const objects = [{ z: 2, a: [10] }, { a: [2], z: 2 }, { a: [1], z: 3 }];
    assert.deepEqual(await context.parallelize(objects, 2)
      .sortBy(context.task((key) => key), true, 2).collect(),
    [objects[2], objects[1], objects[0]]);
    const grouped = await context.parallelizePairs([
      [{ a: 1, b: 2 }, 1], [{ b: 2, a: 1 }, 2],
    ], 2).reduceByKey(context.task((a, b) => a + b), 2).collect();
    assert.deepEqual(grouped, [[{ a: 1, b: 2 }, 3]]);
  });

  test(`pair transformations and shared shuffle results in ${remote ? 'remote' : 'local'} execution`, async (t) => {
    const worker = remote ? await SparkWorkerServer.start({ authToken: token }) : undefined;
    const conf = new SparkConf().setMaster(remote ? 'remote' : 'local[3]');
    if (worker) conf.setExecutors([worker.url], token);
    const context = new SparkContext(conf);
    t.after(async () => { await context.stop(); await worker?.close(); });
    const source = context.parallelizePairs([['a', 1], ['a', 2], ['a', 3], ['a', 4]], 4);
    const filtered = source.filter(context.task(([, value]) => value > 2));
    const sum = context.task((left, right) => left + right);
    assert.deepEqual(await filtered.union(filtered).reduceByKey(sum, 1).collect(), [['a', 14]]);
    assert.deepEqual(await filtered.coalesce(1).mapValues(context.task((value) => value * 2))
      .reduceByKey(sum, 1).collect(), [['a', 14]]);
    assert.equal(typeof source.repartition(2).reduceByKey, 'function');
    assert.equal(typeof source.distinct().join, 'function');
    assert.equal(typeof source.sample(false, 1).reduceByKey, 'function');
    assert.equal(typeof source.randomSplit([1, 1])[0].join, 'function');
    assert.equal(typeof source.sortBy(context.task(([, value]) => value)).join, 'function');

    const grouped = source.groupByKey(1);
    assert.deepEqual(await grouped.union(grouped).collect(), [
      ['a', [1, 2, 3, 4]], ['a', [1, 2, 3, 4]],
    ]);
    const mutate = context.task((values) => { values.push(99); return values; });
    assert.deepEqual(await grouped.mapValues(mutate).union(grouped).collect(), [
      ['a', [1, 2, 3, 4, 99]], ['a', [1, 2, 3, 4]],
    ]);
    const cogrouped = source.cogroup(source, 1);
    const mutateGroup = context.task(([left, right]) => { left.push(99); return [left, right]; });
    assert.deepEqual(await cogrouped.mapValues(mutateGroup).union(cogrouped).collect(), [
      ['a', [[1, 2, 3, 4, 99], [1, 2, 3, 4]]],
      ['a', [[1, 2, 3, 4], [1, 2, 3, 4]]],
    ]);
  });
}

test('key equality survives file decoding, numeric storage and serialization', async (t) => {
  const path = await directory(t);
  const file = join(path, 'input.txt');
  await writeFile(file, 'apple,EU,€\n');
  const context = new SparkContext(new SparkConf().setMaster('local[2]'));
  t.after(() => context.stop());
  const left = context.textFile(file, 1).mapToPair((line) => [line.split(',').slice(0, 2), 1]);
  const right = context.parallelizePairs([[['apple', 'EU'], 2]], 1);
  assert.deepEqual(await left.join(right).collect(), [[['apple', 'EU'], [1, 2]]]);
  const keys = new SparkKeyMap();
  const first = { b: [JSON.parse('1.0'), 'EU'], a: new Date(0) };
  const second = { a: new Date(0), b: [1, Buffer.from('EU').toString()] };
  keys.set(first, 4);
  assert.equal(keys.get(second), 4);
  assert.equal(keys.get(deserialize(serialize(first))), 4);
  assert.equal(defaultPartition(first, 23), defaultPartition(second, 23));
  const cycle = { n: 1 }; cycle.self = cycle;
  const copy = deserialize(serialize(cycle));
  keys.set(cycle, 5);
  assert.equal(keys.get(copy), 5);
  assert.equal(compareValues(cycle, copy), 0);
  assert(compareValues({ a: 2 }, { a: 10 }) < 0);
});

test('local shuffle consumers receive independent mutable values', async (t) => {
  const context = new SparkContext(new SparkConf({ master: 'local[2]' }));
  t.after(() => context.stop());
  for (const shuffled of [
    context.parallelize([{ value: 1 }], 1).repartition(1),
    context.parallelizePairs([['a', { value: 1 }]], 1).partitionBy(1).values(),
    context.parallelizePairs([['a', { value: 1 }]], 1).sortByKey().values(),
  ]) {
    const changed = shuffled.map((value) => { value.value = 9; return value; });
    assert.deepEqual(await changed.union(shuffled).collect(), [{ value: 9 }, { value: 1 }]);
  }
  class Counter {
    #value;
    constructor(value) { this.#value = value; }
    add(other) { this.#value += other.#value; return this; }
    value() { return this.#value; }
  }
  const combined = context.parallelizePairs([['a', 1], ['a', 2]], 2)
    .combineByKey((value) => new Counter(value), (counter, value) => counter.add(new Counter(value)),
      (left, right) => left.add(right), 1);
  await assert.rejects(combined.union(combined).collect(), { code: 'UNSUPPORTED_OPERATION' });
  const plain = context.parallelizePairs([['a', 1], ['a', 2]], 2)
    .combineByKey((value) => ({ value }), (counter, value) => { counter.value += value; return counter; },
      (left, right) => { left.value += right.value; return left; }, 1);
  assert.deepEqual(await plain.union(plain).collect(), [['a', { value: 3 }], ['a', { value: 3 }]]);
});

test('remote accumulator updates are bounded by accumulator count', async (t) => {
  const worker = await SparkWorkerServer.start({ authToken: token, maxResponseBytes: 2048 });
  const context = new SparkContext(new SparkConf().setMaster('remote').setExecutors([worker.url], token));
  t.after(async () => { await context.stop(); await worker.close(); });
  const long = context.longAccumulator();
  const double = context.doubleAccumulator();
  const update = context.task((value) => {
    for (let index = 0; index < 200_000; index += 1) {
      long.add(2n);
      double.add(0.5);
    }
    return value;
  }, { long, double });
  assert.deepEqual(await context.parallelize([1], 1).map(update).collect(), [1]);
  assert.equal(long.sum(), 400_000n);
  assert.equal(long.count(), 200_000n);
  assert.equal(double.sum(), 100_000);
  assert.equal(double.count(), 200_000n);
});

test('remote tasks have independent JavaScript globals', async (t) => {
  const worker = await SparkWorkerServer.start({ authToken: token });
  const context = new SparkContext(new SparkConf().setMaster('remote').setExecutors([worker.url], token));
  t.after(async () => { await context.stop(); await worker.close(); });
  const change = context.task(() => { Math.max = () => 123; return Math.max(1, 2); });
  const read = context.task(() => Math.max(1, 2));
  assert.deepEqual(await context.parallelize([0], 1).map(change).collect(), [123]);
  assert.deepEqual(await context.parallelize([0], 1).map(read).collect(), [2]);
  assert.equal(Math.max(1, 2), 2);
});

test('local deadlines retain slots until the callback settles', { timeout: 5000 }, async (t) => {
  const context = new SparkContext(new SparkConf({ master: 'local[1]', taskTimeoutMs: 30 }));
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  t.after(async () => { release.resolve(); await context.stop(); });
  const pending = context.parallelize([1], 1).map(async (value) => {
    started.resolve();
    await release.promise;
    return value;
  }).collect();
  const rejected = assert.rejects(pending, { code: 'TASK_FAILED', message: /deadline/ });
  await started.promise;
  await rejected;
  let ran = false;
  const next = context.parallelize([2], 1).map((value) => { ran = true; return value; }).collect();
  await nextTurn();
  assert.equal(ran, false);
  release.resolve();
  assert.deepEqual(await next, [2]);
});

test('local master uses one attempt by default and supports explicit retries', async (t) => {
  const once = new SparkContext(new SparkConf({ master: 'local[1]' }));
  const twice = new SparkContext(new SparkConf({ master: 'local[1,2]' }));
  t.after(async () => { await once.stop(); await twice.stop(); });
  for (const [context, expected] of [[once, 1], [twice, 2]]) {
    let attempts = 0;
    await assert.rejects(context.parallelize([1], 1).map(() => {
      attempts += 1; throw new Error('failed');
    }).collect(), /failed/);
    assert.equal(attempts, expected);
  }
});

test('DataFrame rows respect declared types and nullability', async (t) => {
  const session = new SparkSession(new SparkContext(new SparkConf({ master: 'local[2]' })));
  t.after(() => session.stop());
  const schema = [{ name: 'id', type: 'integer', nullable: false }];
  for (const value of [2.5, null, '2', 2 ** 31]) {
    const frame = session.createDataFrame(session.sparkContext.parallelize([[value]], 1), schema);
    await assert.rejects(frame.collect(), /does not match/);
  }
  assert.deepEqual(await session.createDataFrame(
    session.sparkContext.parallelize([[2], [null]], 1), [{ name: 'id', type: 'integer' }],
  ).collect(), [[2], [null]]);
});

test('file inputs follow links and avoid directory cycles', { skip: process.platform === 'win32' }, async (t) => {
  const root = await directory(t);
  const input = join(root, 'input');
  await mkdir(input);
  await writeFile(join(root, 'actual.txt'), 'hello\n');
  await symlink(join(root, 'actual.txt'), join(input, 'linked.txt'));
  await symlink(input, join(input, 'cycle'));
  const context = new SparkContext(new SparkConf({ master: 'local[2]' }));
  t.after(() => context.stop());
  assert.deepEqual(await context.textFile(input).collect(), ['hello']);
});

test('pipe finishes when a command exits with a background child', {
  skip: process.platform === 'win32', timeout: 5000,
}, async () => {
  const script = 'require("node:child_process").spawn(process.execPath,["-e","setInterval(()=>{},1000)"],{stdio:"inherit"}).unref(); console.log("done")';
  async function* input() { await new Promise(() => {}); }
  const result = [];
  for await (const line of pipePartition(input(), [process.execPath, '-e', script], {},
    new AbortController().signal)) result.push(line);
  assert.deepEqual(result, ['done']);
});

test('workers release abandoned context data and keep live contexts renewed', { timeout: 8000 }, async (t) => {
  const root = await directory(t);
  const worker = await SparkWorkerServer.start({ authToken: token, shuffleDirectory: root, contextLeaseMs: 900 });
  const context = new SparkContext(new SparkConf({
    master: 'remote', executorHeartbeatIntervalMs: 100,
  }).setExecutors([worker.url], token));
  t.after(async () => { await context.stop(); await worker.close(); });
  const headers = { authorization: `Bearer ${token}` };
  const address = { contextId: 'abandoned', shuffleId: 'shuffle', mapPartitionId: 0,
    attemptNumber: 0, reducePartitionId: 0 };
  assert.equal((await fetch(`${worker.url}/v1/shuffles`, {
    method: 'PUT', headers, body: serialize({ address, records: [1] }),
  })).status, 204);
  assert.equal((await fetch(`${worker.url}/v1/broadcasts`, {
    method: 'PUT', headers, body: serialize({
      __sparkBroadcast: true, contextId: 'abandoned', id: 0, value: 'value',
    }),
  })).status, 204);
  const pause = context.task(async (value) => {
    await new Promise((resolve) => setTimeout(resolve, 1400));
    return value;
  });
  assert.deepEqual(await context.parallelize([1], 1).map(pause).collect(), [1]);
  assert.equal(worker.cachedBroadcastCount, 0);
  const entries = await readdir(root, { recursive: true });
  assert.equal(entries.some((entry) => entry.includes('abandoned')), false);
});

test('worker startup removes abandoned owned directories', { skip: process.platform === 'win32' }, async (t) => {
  const root = await directory(t);
  const abandoned = join(root, 'spark-typescript-worker-abandoned');
  const live = join(root, 'spark-typescript-worker-live');
  await mkdir(abandoned); await mkdir(live);
  await writeFile(join(abandoned, '.owner.json'), JSON.stringify({ version: 1, pid: 2147483647 }));
  await writeFile(join(live, '.owner.json'), JSON.stringify({ version: 1, pid: process.pid }));
  const store = await ShuffleBlockStore.create(root);
  await store.close();
  assert.deepEqual(await readdir(root), ['spark-typescript-worker-live']);
});

test('network endpoints require encrypted transport outside loopback', async () => {
  assert.throws(() => new SparkContext(new SparkConf({
    master: 'remote', executorUrls: ['http://worker.example'], executorToken: token,
  })), /HTTPS/);
  await assert.rejects(SparkWorkerServer.start({ authToken: token, host: '0.0.0.0' }), /TLS/);
  await assert.rejects(SparkWorkerServer.start({ authToken: token, tls: {} }), /TLS/);
  await assert.rejects(SparkWorkerServer.start({ authToken: token, contextLeaseMs: 1 }), /contextLeaseMs/);
  assert.throws(() => new SparkContext(new SparkConf({ executorHeartbeatIntervalMs: 1 })), /heartbeat/);
});

test('workers accept TLS connections', {
  skip: spawnSync('openssl', ['version']).status !== 0,
}, async (t) => {
  const root = await directory(t);
  const keyPath = join(root, 'key.pem'); const certPath = join(root, 'cert.pem');
  const result = spawnSync('openssl', ['req', '-x509', '-newkey', 'rsa:2048', '-nodes',
    '-keyout', keyPath, '-out', certPath, '-days', '1', '-subj', '/CN=localhost',
    '-addext', 'subjectAltName=DNS:localhost,IP:127.0.0.1']);
  assert.equal(result.status, 0, result.stderr.toString());
  const worker = await SparkWorkerServer.start({
    authToken: token, tls: { key: await readFile(keyPath), cert: await readFile(certPath) },
  });
  t.after(() => worker.close());
  const child = await promisify(execFile)(process.execPath, ['--input-type=module', '-e', `
    import { SparkConf, SparkContext } from './dist/index.js';
    const context = new SparkContext(new SparkConf().setMaster('remote')
      .setExecutors([process.env.TEST_URL], 'review-regression-test-token'));
    try { console.log(String(await context.parallelize([1, 2], 1).count())); }
    finally { await context.stop(); }
  `], { cwd: process.cwd(), env: { ...process.env, NODE_EXTRA_CA_CERTS: certPath, TEST_URL: worker.url },
    timeout: 5000 });
  assert.equal(child.stdout.toString().trim(), '2');
});
