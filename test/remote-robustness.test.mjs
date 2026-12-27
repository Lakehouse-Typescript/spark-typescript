import assert from 'node:assert/strict';
import { fork, spawn } from 'node:child_process';
import { once } from 'node:events';
import { access, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { createServer, request as httpRequest } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

import { SparkConf, SparkContext, SparkWorkerServer } from '../dist/index.js';
import { TaskDeadline } from '../dist/executor-health.js';

const token = 'remote-robustness-test-token';

async function startRemote(t, { workers = 1, options = {}, conf = {} } = {}) {
  const servers = await Promise.all(Array.from({ length: workers }, () =>
    SparkWorkerServer.start({ authToken: token, ...options })));
  const context = connect(t, servers.map(({ url }) => url), conf);
  t.after(() => Promise.all(servers.map((server) => server.close())));
  return { context, servers };
}

function connect(t, urls, conf = {}) {
  const settings = new SparkConf().setMaster('remote').setExecutors(urls, token);
  for (const [key, value] of Object.entries(conf)) settings.set(key, String(value));
  const context = new SparkContext(settings);
  t.after(() => context.stop());
  return context;
}

/** Forwards requests to a worker. The handler may answer a request itself. */
async function startProxy(t, target, intercept = () => false) {
  const server = createServer(async (request, response) => {
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    if (await intercept(request, response)) return;
    const headers = Object.fromEntries(Object.entries(request.headers)
      .filter(([name]) => name === 'authorization' || name.startsWith('x-spark')));
    const upstream = await fetch(target + request.url.replace(/^\/prefix/u, ''), {
      method: request.method, headers,
      ...(chunks.length === 0 ? {} : { body: Buffer.concat(chunks) }),
    });
    const type = upstream.headers.get('content-type');
    response.writeHead(upstream.status, type === null ? {} : { 'content-type': type });
    response.end(Buffer.from(await upstream.arrayBuffer()));
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  t.after(async () => {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });
  return `http://127.0.0.1:${server.address().port}`;
}

/** Starts a worker in its own process, so that a test can freeze it. */
async function forkWorker(t, options = {}) {
  const child = fork('-e', [`
    import('./dist/index.js').then(async ({ SparkWorkerServer }) => {
      const worker = await SparkWorkerServer.start(${JSON.stringify({ authToken: token, ...options })});
      process.send(worker.url);
      process.on('disconnect', () => process.exit());
    });
  `], { execArgv: [], stdio: ['ignore', 'inherit', 'inherit', 'ipc'] });
  t.after(() => { child.kill('SIGCONT'); child.kill('SIGKILL'); });
  const [url] = await once(child, 'message');
  return { child, url };
}

test('remote callbacks recognize built-in classes in rows, captures and broadcasts', async (t) => {
  const { context } = await startRemote(t);
  const describe = context.task((value) => [
    value instanceof Date ? 'date' : value instanceof Map ? 'map' :
      value instanceof Uint8Array ? 'bytes' : Array.isArray(value) && value instanceof Array ? 'array' :
        Object.getPrototypeOf(value) === Object.prototype ? 'object' : 'other',
    captured instanceof Set, shared.value instanceof Map,
  ], { captured: new Set([1]), shared: context.broadcast(new Map([[1, 2]])) });
  assert.deepEqual(
    await context.parallelize([new Date(0), new Map(), Uint8Array.of(1), [1], { a: 1 }], 2)
      .map(describe).collect(),
    ['date', 'map', 'bytes', 'array', 'object'].map((name) => [name, true, true]),
  );
});

test('one function can be registered several times with different captures', async (t) => {
  const { context } = await startRemote(t);
  const scale = (value) => value * factor;
  const base = context.parallelize([1, 2, 3], 1);
  const doubled = base.map(context.task(scale, { factor: 2 }));
  const tripled = base.mapInWorkers(scale, { factor: 3 });
  const quadrupled = base.map(context.task(scale, { factor: 4 }));
  assert.deepEqual(await doubled.collect(), [2, 4, 6]);
  assert.deepEqual(await tripled.collect(), [3, 6, 9]);
  assert.deepEqual(await quadrupled.collect(), [4, 8, 12]);
});

test('captures may hold broadcasts and accumulators inside other values', async (t) => {
  const { context } = await startRemote(t);
  const counter = context.longAccumulator();
  const settings = {
    nested: { rate: context.broadcast(7) },
    list: [context.broadcast(100)],
    byName: new Map([['counter', counter]]),
    when: new Date(5),
  };
  settings.self = settings;
  const add = context.task((value) => {
    settings.byName.get('counter').add(1);
    return value + settings.self.nested.rate.value + settings.list[0].value +
      settings.when.getTime();
  }, { settings });
  assert.deepEqual(await context.parallelize([1, 2], 2).map(add).collect(), [113, 114]);
  assert.equal(counter.value(), 2n);
  assert.equal(settings.nested.rate.value, 7);
  const other = new SparkContext(new SparkConf().setMaster('local'));
  t.after(() => other.stop());
  assert.throws(() => context.task(() => 1, { deep: [other.broadcast(1)] }), /created by this/);
});

test('remote shuffles reject class instances like local shuffles', async (t) => {
  const { context } = await startRemote(t);
  const create = context.task((id) => {
    class Sku { constructor(value) { this.value = value; } }
    return [new Sku(id % 2), 1];
  });
  const add = context.task((left, right) => left + right);
  const pairs = context.parallelize([0, 1, 2, 3], 2).mapToPair(create);
  await assert.rejects(pairs.reduceByKey(add, 3).collect(), { code: 'UNSUPPORTED_OPERATION' });
  await assert.rejects(pairs.partitionBy(2).collect(), { code: 'UNSUPPORTED_OPERATION' });
});

test('remote callbacks can import modules and use platform globals', async (t) => {
  const { context } = await startRemote(t);
  const inspect = context.task(async (value) => {
    const { createHash } = await import('node:crypto');
    return [createHash('sha256').update(value).digest('hex').slice(0, 8), atob(btoa(value)),
      typeof crypto.randomUUID, typeof ReadableStream];
  });
  assert.deepEqual(await context.parallelize(['a'], 1).map(inspect).collect(),
    [['ca978112', 'a', 'function', 'function']]);
});

test('errors outside the promise chain of a task do not stop the worker', async (t) => {
  const { context, servers: [worker] } = await startRemote(t, {
    conf: { 'spark.task.maxFailures': 1 },
  });
  const floating = context.task((value) => {
    void Promise.reject(new Error('nobody waits'));
    return value;
  });
  assert.deepEqual(await context.parallelize([1], 1).map(floating).collect(), [1]);
  const crash = context.task(() => new Promise(() => {
    setTimeout(() => { throw new Error('thrown in a timer'); }, 5);
  }));
  await assert.rejects(context.parallelize([1], 1).map(crash).collect(), /thrown in a timer/);
  const exit = context.task(() => process.exit(3));
  await assert.rejects(context.parallelize([1], 1).map(exit).collect(), /exited with code 3/);
  assert.equal(await context.parallelize([1, 2], 2).count(), 2n);
  assert.equal(worker.activeTaskCount, 0);
});

test('a worker answers and closes while callbacks block or never settle', async (t) => {
  const { context, servers: [worker] } = await startRemote(t, {
    conf: { 'spark.task.maxFailures': 1, 'spark.task.timeoutMs': 400 },
  });
  const never = context.task(() => new Promise(() => undefined));
  const busy = context.task(() => { for (;;); });
  const jobs = [never, busy].map((callback) =>
    assert.rejects(context.parallelize([1], 1).map(callback).collect(), /deadline/));
  await delay(150);
  const startedAt = performance.now();
  assert.equal((await fetch(`${worker.url}/health`)).status, 200);
  assert.ok(performance.now() - startedAt < 1_000);
  await Promise.all(jobs);
  await worker.close();
  assert.equal(worker.activeTaskCount, 0);
});

test('a busy task keeps the lease and the output of its context', async (t) => {
  const { context } = await startRemote(t, {
    options: { contextLeaseMs: 300 }, conf: { 'spark.executor.heartbeatIntervalMs': 50 },
  });
  const busy = context.task((value) => {
    const end = performance.now() + 5;
    while (performance.now() < end);
    return [value % 2, 1];
  });
  const add = context.task((left, right) => left + right);
  assert.deepEqual(
    await context.range(0, 200, 1, 1).mapToPair(busy).reduceByKey(add, 1).collect(),
    [[0, 100], [1, 100]],
  );
});

test('the idle lease starts after a long task finishes', async t => {
  const { context, servers: [worker] } = await startRemote(t, {
    options: { contextLeaseMs: 600 },
    conf: { 'spark.executor.heartbeatIntervalMs': 10000 },
  });
  const lookup = context.broadcast(7);
  const slow = context.task(async value => {
    await new Promise(resolve => setTimeout(resolve, 650));
    return value + lookup.value;
  }, { lookup });
  assert.deepEqual(await context.parallelize([1], 1).map(slow).collect(), [8]);
  await delay(300);
  assert.equal(worker.cachedBroadcastCount, 1);
  await context.stop();
  assert.equal(worker.cachedBroadcastCount, 0);
});

test('long tasks keep their response open with padding', async (t) => {
  const { context, servers: [worker] } = await startRemote(t, {
    options: { contextLeaseMs: 300 }, conf: { 'spark.task.maxFailures': 1 },
  });
  const slow = context.task(async (value) => {
    await new Promise((resolve) => setTimeout(resolve, 350));
    if (value < 0) throw new RangeError('negative');
    return value;
  });
  const arrivals = [];
  const originalFetch = globalThis.fetch;
  t.mock.method(globalThis, 'fetch', async (url, options) => {
    const response = await originalFetch(url, options);
    if (new URL(url).pathname === '/v1/tasks') arrivals.push(performance.now());
    return response;
  });
  const startedAt = performance.now();
  assert.deepEqual(await context.parallelize([5], 1).map(slow).collect(), [5]);
  assert.ok(arrivals[0] - startedAt < 340, 'headers arrive while the task still runs');
  await assert.rejects(context.parallelize([-1], 1).map(slow).collect(), (error) => {
    assert.match(error.message, /failed: negative/);
    assert.equal(error.cause.name, 'RangeError');
    assert.match(error.cause.stack, /RangeError: negative/);
    return true;
  });
  assert.equal(worker.completedTaskCount, 1);
});

test('broadcasts return to a worker that has restarted', async (t) => {
  let worker = await SparkWorkerServer.start({ authToken: token });
  t.after(() => worker.close());
  const context = connect(t, [worker.url]);
  const factor = context.broadcast(10);
  const scale = context.task((value) => value * factor.value, { factor });
  const run = () => context.parallelize([1, 2], 2).map(scale).collect();
  assert.deepEqual(await run(), [10, 20]);
  await worker.close();
  worker = await SparkWorkerServer.start({ authToken: token, port: Number(new URL(worker.url).port) });
  assert.deepEqual(await run(), [10, 20]);
  assert.equal(worker.broadcastUploadCount, 1);
});

test('oversized requests are explained and leave the connection usable', async (t) => {
  const { context } = await startRemote(t, {
    options: { maxRequestBytes: 64 * 1024 },
    conf: { 'spark.task.maxFailures': 1, 'spark.task.timeoutMs': 5_000 },
  });
  for (let round = 0; round < 3; round += 1) {
    await assert.rejects(context.parallelize(['x'.repeat(4 * 1024 * 1024)], 1).count(),
      /HTTP 413: Worker request of \d+ bytes exceeds .*maxRequestBytes.*Partition 0/);
    assert.deepEqual(
      await Promise.all([1, 2, 3].map(() => context.parallelize([1], 1).count())), [1n, 1n, 1n],
    );
  }
});

test('tasks move on from executors that refuse connections', async (t) => {
  const { context, servers } = await startRemote(t, { workers: 7 });
  await Promise.all(servers.slice(0, 5).map((server) => server.close()));
  assert.equal(await context.parallelize([1, 2, 3, 4, 5, 6, 7], 7).count(), 7n);
  await Promise.all(servers.slice(5).map((server) => server.close()));
  await assert.rejects(context.parallelize([1], 1).count(),
    { code: 'TASK_FAILED', message: /Executor http:.* is unreachable: .*ECONNREFUSED/ });
});

test('a silent shuffle server is replaced within the task deadline', async (t) => {
  const { servers: [healthy, hidden] } = await startRemote(t, { workers: 2 });
  const silent = await startProxy(t, hidden.url, (request) => request.method === 'GET');
  const context = connect(t, [healthy.url, silent], { 'spark.task.timeoutMs': 2_000 });
  assert.equal(await context.parallelize([1, 2, 3, 4], 4).repartition(2).count(), 4n);
});

test('one repair restores every map output of a lost executor', async (t) => {
  const { servers: [healthy, hidden] } = await startRemote(t, { workers: 2 });
  let reducers = 0;
  const count = (request) => {
    if (request.url === '/v1/tasks' && request.headers['x-spark-shuffle'] === undefined) reducers += 1;
    return false;
  };
  const front = await startProxy(t, healthy.url, count);
  const failing = await startProxy(t, hidden.url, (request, response) => {
    if (request.method !== 'GET') return count(request);
    response.writeHead(404).end();
    return true;
  });
  const context = connect(t, [front, failing]);
  const sum = await context.range(0, 40, 1, 20).repartition(1).reduce(
    context.task((left, right) => left + right),
  );
  assert.equal(sum, 780);
  assert.ok(reducers <= 4, `the reducer ran ${reducers} times`);
});

test('a frozen executor is detected before the task deadline', {
  skip: process.platform === 'win32',
}, async (t) => {
  const healthy = await SparkWorkerServer.start({ authToken: token });
  t.after(() => healthy.close());
  const frozen = await forkWorker(t);
  const context = connect(t, [healthy.url, frozen.url], {
    'spark.executor.heartbeatIntervalMs': 100, 'spark.task.timeoutMs': 120_000,
  });
  assert.equal(await context.parallelize([1, 2, 3, 4], 4).count(), 4n);
  frozen.child.kill('SIGSTOP');
  const startedAt = performance.now();
  assert.equal(await context.parallelize([1, 2, 3, 4], 4).count(), 4n);
  assert.ok(performance.now() - startedAt < 60_000);
  const next = performance.now();
  assert.equal(await context.parallelize([1, 2, 3, 4], 4).repartition(2).count(), 4n);
  assert.ok(performance.now() - next < 5_000, 'later jobs avoid the frozen executor');
});

test('long chains of unions run remotely', async (t) => {
  const { context } = await startRemote(t);
  let rows = context.parallelize([0], 1);
  for (let index = 1; index <= 600; index += 1) rows = rows.union(context.emptyRDD(0));
  assert.deepEqual(await rows.collect(), [0]);
  let mapped = context.parallelize([0], 1);
  const next = context.task((value) => value + 1);
  for (let index = 0; index < 60; index += 1) {
    mapped = mapped.union(context.parallelize([], 1)).map(next);
  }
  assert.deepEqual(await mapped.collect(), [60]);
});

async function shuffleBlocks(directory) {
  return (await readdir(directory, { recursive: true })).filter(path => path.endsWith('.block'));
}

async function assertShuffleCleanup(directory, attempts) {
  for (let attempt = 0; attempt < attempts; attempt++) {
    try {
      if ((await shuffleBlocks(directory)).length === 0) return;
    } catch (error) {
      // A worker can remove a subdirectory between recursive readdir calls.
      // Retry the entire listing so a partial scan never counts as success.
      if (error.code !== 'ENOENT' || error.path === directory) throw error;
    }
    await delay(50);
  }
  assert.deepEqual(await shuffleBlocks(directory), []);
}

test('cancelled shuffles leave no blocks behind', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-cancelled-shuffles-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const { context } = await startRemote(t, { options: { shuffleDirectory: directory } });
  const rows = Array.from({ length: 5_000 }, (_, index) => 'r'.repeat(200) + index);
  for (let round = 0; round < 15; round += 1) {
    await context.parallelize(rows, 4).repartition(16)
      .count({ signal: AbortSignal.timeout(5 + round * 8) }).catch(() => undefined);
  }
  await assertShuffleCleanup(directory, 100);
});

test('executor URLs may contain a path and tokens may end with a newline', async (t) => {
  const worker = await SparkWorkerServer.start({ authToken: `${token}\n` });
  t.after(() => worker.close());
  const proxy = await startProxy(t, worker.url);
  const context = new SparkContext(new SparkConf().setMaster('remote')
    .setExecutors([`${proxy}/prefix`], `${token}\r\n`));
  t.after(() => context.stop());
  assert.equal(await context.parallelize([1, 2], 2).repartition(2).count(), 2n);
  const wrong = new SparkContext(new SparkConf().setMaster('remote')
    .setExecutors([worker.url], 'another-token-of-enough-length'));
  t.after(() => wrong.stop());
  await assert.rejects(wrong.parallelize([1], 1).count(), /HTTP 401: .*token does not match/);
});

test('workers limit concurrent tasks and drivers can use several cores per executor', async (t) => {
  const { context } = await startRemote(t, {
    options: { maxConcurrentTasks: 2 }, conf: { 'spark.executor.cores': 4 },
  });
  const interval = context.task(async () => {
    const start = Date.now();
    await new Promise((resolve) => setTimeout(resolve, 80));
    return [start, Date.now()];
  });
  const intervals = await context.parallelize([1, 2, 3, 4, 5, 6], 6).map(interval).collect();
  const overlap = Math.max(...intervals.map(([start]) =>
    intervals.filter(([from, to]) => from <= start && start < to).length));
  assert.equal(overlap, 2);
  await assert.rejects(SparkWorkerServer.start({ authToken: token, maxConcurrentTasks: 0 }),
    /maxConcurrentTasks/);
  assert.throws(() => new SparkContext(new SparkConf().set('spark.executor.cores', '0')), /cores/);
});

test('threads that end are replaced', async (t) => {
  const { context, servers: [worker] } = await startRemote(t, {
    options: { maxConcurrentTasks: 1 }, conf: { 'spark.task.maxFailures': 1 },
  });
  const run = (callback) => context.parallelize([1], 1).map(context.task(callback)).collect();

  // This thread ends after its task has finished.
  assert.deepEqual(await run((value) => {
    setTimeout(() => process.exit(0), 20);
    return value;
  }), [1]);
  await delay(300);
  assert.deepEqual(await run((value) => value + 1), [2]);

  await assert.rejects(run(() => {
    process.removeAllListeners('uncaughtException');
    setTimeout(() => { throw new Error('thread broke'); }, 1);
    return new Promise(() => {});
  }), /Remote task thread failed: thread broke/);
  await assert.rejects(run(() => {
    process.exit(7);
  }), /Remote task thread exited with code 7/);
  assert.deepEqual(await run((value) => value + 2), [3]);
  assert.equal(worker.activeTaskCount, 0);
});

test('drivers take turns when a worker has fewer threads than drivers', async (t) => {
  const { context: first, servers: [worker] } = await startRemote(t, {
    options: { maxConcurrentTasks: 1 },
  });
  const [second, third] = [connect(t, [worker.url]), connect(t, [worker.url])];
  const threadOf = async (context) => (await context.parallelize([1], 1)
    .map(context.task(async () => (await import('node:worker_threads')).threadId)).collect())[0];
  // A worker keeps a spare thread, so that two drivers can alternate cheaply.
  const threads = [await threadOf(first), await threadOf(second)];
  assert.notEqual(threads[0], threads[1]);
  assert.deepEqual([await threadOf(first), await threadOf(second)], threads);
  assert.ok(!threads.includes(await threadOf(third)));
  assert.notDeepEqual([await threadOf(first), await threadOf(second)], threads);
  const mixed = await Promise.all([first, second, third, first, second, third].map(threadOf));
  assert.equal(new Set(mixed.slice(0, 3)).size, 3);
});

test('a long task explains a result that is too large', async (t) => {
  const { context } = await startRemote(t, {
    options: { contextLeaseMs: 300, maxResponseBytes: 2_000 },
    conf: { 'spark.task.maxFailures': 1, 'spark.executor.heartbeatIntervalMs': 50 },
  });
  const slow = context.task(async () => {
    await new Promise((resolve) => setTimeout(resolve, 400));
    return 'x'.repeat(5_000);
  });
  await assert.rejects(context.parallelize([1], 1).map(slow).collect(),
    /response exceeds the configured byte limit/);
});

test('workers reject broken certificates and request targets', async (t) => {
  await assert.rejects(SparkWorkerServer.start({
    authToken: token, tls: { key: 'broken', cert: 'broken' },
  }));
  const { servers: [worker] } = await startRemote(t);
  const { hostname, port } = new URL(worker.url);
  const status = await new Promise((resolve, reject) => {
    httpRequest({ hostname, port, path: '//' }, (response) => {
      response.resume();
      resolve(response.statusCode);
    }).on('error', reject).end();
  });
  assert.equal(status, 404);
});

test('tasks recover shuffle files that disappear after two stages', { timeout: 60_000 }, async (t) => {
  for (const cores of [1, 4]) {
    const directory = await mkdtemp(join(tmpdir(), 'spark-lost-shuffles-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const { context } = await startRemote(t, {
      options: { shuffleDirectory: directory }, conf: { 'spark.executor.cores': cores },
    });
    const files = { started: join(directory, 'started'), resume: join(directory, 'resume') };
    const add = context.task((left, right) => left + right);
    const counts = context.range(0, 400, 1, 4)
      .mapToPair(context.task((value) => [value % 40, 1])).reduceByKey(add, 4)
      .mapToPair(context.task(([key, count]) => [key % 8, count])).reduceByKey(add, 4)
      .mapPartitions(context.task(async function* (values) {
        const { access: find, writeFile: write } = await import('node:fs/promises');
        await write(files.started, '');
        while (await find(files.resume).then(() => false, () => true)) {
          await new Promise((resolve) => setTimeout(resolve, 10));
        }
        yield* values;
      }, { files })).collect();
    while (await access(files.started).then(() => false, () => true)) await delay(10);
    // Several tasks now need outputs of both shuffles, and repairs need task slots.
    for (const worker of await readdir(directory, { withFileTypes: true })) {
      if (!worker.isDirectory()) continue;
      for (const owner of await readdir(join(directory, worker.name), { withFileTypes: true })) {
        if (owner.isDirectory()) await rm(join(directory, worker.name, owner.name), { recursive: true });
      }
    }
    await writeFile(files.resume, '');
    assert.deepEqual((await counts).sort(([left], [right]) => left - right),
      Array.from({ length: 8 }, (_, key) => [key, 50]), `${cores} cores`);
  }
});

test('a driver without reachable executors ends with an error', async () => {
  const script = `
    import { SparkConf, SparkContext } from './dist/index.js';
    const context = new SparkContext(new SparkConf().setMaster('remote')
      .setExecutors(['http://127.0.0.1:1'], '${token}'));
    await context.parallelize([1], 1).map(context.task((value) => value)).collect();
  `;
  const child = spawn(process.execPath, ['--input-type=module', '-e', script], {
    stdio: ['ignore', 'ignore', 'pipe'],
  });
  const errors = Array.fromAsync(child.stderr.setEncoding('utf8'));
  const [code] = await once(child, 'exit');
  assert.equal(code, 1);
  assert.match((await errors).join(''), /is unreachable/);
});

test('waiting for a worker thread does not count against the task deadline', async (t) => {
  const { context: busy, servers: [worker] } = await startRemote(t, {
    options: { maxConcurrentTasks: 1 },
  });
  const context = connect(t, [worker.url], {
    'spark.task.timeoutMs': 1_000, 'spark.task.maxFailures': 1,
  });
  const occupy = async (wait) => {
    const running = busy.parallelize([wait], 1).map(busy.task(async (value) => {
      await new Promise((resolve) => setTimeout(resolve, value));
      return value;
    })).collect();
    while (worker.activeTaskCount === 0) await delay(5);
    return { running };
  };
  const run = (callback, options) => context.parallelize([1, 2], 1).map(context.task(callback)).collect(options);
  // Give cold thread startup its own budget. Restore the real deadline before
  // testing both the queued task and the task that never finishes.
  const warmup = t.mock.method(TaskDeadline.prototype, 'start', () => {});
  try {
    assert.deepEqual(await run(value => value, { signal: AbortSignal.timeout(15_000) }), [1, 2]);
  } finally {
    warmup.mock.restore();
  }

  const long = await occupy(2_000);
  assert.deepEqual(await run((value) => value * 2), [2, 4]);
  assert.deepEqual(await long.running, [2_000]);

  // The deadline applies once the task has a thread.
  const short = await occupy(200);
  await assert.rejects(run(() => new Promise(() => {})), /exceeded the 1000ms deadline/);
  assert.deepEqual(await short.running, [200]);
});

test('errors that cannot be described normally still fail their task', { timeout: 20_000 }, async (t) => {
  const { context } = await startRemote(t, { conf: { 'spark.task.maxFailures': 1 } });
  const run = (callback) => context.parallelize([1], 1).map(context.task(callback)).collect();
  await assert.rejects(run(() => {
    throw Object.assign(new Error('boom'), { message: () => 1 });
  }), { code: 'TASK_FAILED' });
  await assert.rejects(run(() => {
    throw Object.assign(new Error('boom'), { name: Symbol('name') });
  }), /boom/);
  await assert.rejects(run(() => {
    Error.prepareStackTrace = (_error, frames) => frames;
    throw new Error('boom');
  }), /boom/);
  await assert.rejects(run(() => { throw null; }), /null/);
  await assert.rejects(run(() => {
    throw { get message() { throw new Error('hidden'); }, toString() { throw new Error('hidden'); } };
  }), { code: 'TASK_FAILED' });
});

test('a task that changes built-in objects does not affect later tasks', async (t) => {
  const { context } = await startRemote(t);
  const run = async (callback) => (await context.parallelize([1], 1)
    .map(context.task(callback)).collect())[0];
  const changes = [
    () => { Object.getPrototypeOf(new Map().entries()).next = () => ({ done: true }); },
    () => { Object.getPrototypeOf((async () => {}).constructor.prototype).extra = 1; },
    () => { Object.defineProperty(Array.prototype, 'at', { get: () => () => 'changed' }); },
    () => { Object.setPrototypeOf(Set.prototype, Map.prototype); },
    () => { Intl.NumberFormat = undefined; },
    () => { Math.max = () => 0; },
  ];
  for (const change of changes) {
    await run(change);
    assert.deepEqual(await run(() => [
      [...new Map([[1, 2]]).entries()].length, (() => {}).extra ?? null, [5].at(0),
      Object.getPrototypeOf(Set.prototype) === Object.prototype, typeof Intl.NumberFormat, Math.max(1, 2),
    ]), [1, null, 5, true, 'function', 2], String(change));
  }
});

test('an executor that answers again deletes the shuffle files it missed', {
  skip: process.platform === 'win32', timeout: 60_000,
}, async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-stale-shuffles-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const healthy = await SparkWorkerServer.start({ authToken: token });
  t.after(() => healthy.close());
  const frozen = await forkWorker(t, { shuffleDirectory: directory, contextLeaseMs: 300_000 });
  const context = connect(t, [healthy.url, frozen.url], {
    'spark.executor.heartbeatIntervalMs': 100, 'spark.task.timeoutMs': 4_000,
  });
  const sums = context.range(0, 100, 1, 4).mapToPair(context.task((value) => [value % 5, 1]))
    .reduceByKey(context.task((left, right) => left + right), 4)
    .mapPartitions(context.task(async (values) => {
      await new Promise((resolve) => setTimeout(resolve, 300));
      return values;
    })).collect();
  while ((await shuffleBlocks(directory)).length === 0) await delay(5);
  await delay(100);
  frozen.child.kill('SIGSTOP');
  assert.equal((await sums).length, 5);
  assert.ok((await shuffleBlocks(directory)).length > 0);
  frozen.child.kill('SIGCONT');
  await assertShuffleCleanup(directory, 200);
});
