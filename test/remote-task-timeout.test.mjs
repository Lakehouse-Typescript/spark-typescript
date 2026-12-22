import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { test } from 'node:test';
import { deserialize } from 'node:v8';
import { SparkConf, SparkContext, SparkWorkerServer } from '../dist/index.js';

const token = 'remote-task-timeout-test-token';

async function proxyWorker(workerUrl, index, attempts) {
  const server = createServer(async (request, response) => {
    if (request.method !== 'POST' || request.url !== '/v1/tasks') {
      response.writeHead(204);
      response.end();
      return;
    }
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    const body = Buffer.concat(chunks);
    const task = deserialize(body);
    attempts.push({ worker: index, attempt: task.attemptNumber });
    if (task.attemptNumber === 0) return;
    const upstream = await fetch(`${workerUrl}/v1/tasks`, {
      method: 'POST',
      headers: {
        authorization: request.headers.authorization,
        'content-type': 'application/vnd.spark-typescript.task',
      },
      body,
    });
    response.writeHead(upstream.status, { 'content-type': upstream.headers.get('content-type') });
    response.end(Buffer.from(await upstream.arrayBuffer()));
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  return {
    url: `http://127.0.0.1:${server.address().port}`,
    async close() {
      server.closeAllConnections();
      await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    },
  };
}

test('a frozen remote attempt times out and retries on another worker', async (t) => {
  const worker = await SparkWorkerServer.start({ authToken: token });
  const attempts = [];
  const proxies = await Promise.all([0, 1].map((index) => proxyWorker(worker.url, index, attempts)));
  const context = new SparkContext(new SparkConf({ taskTimeoutMs: 2500 }).setMaster('remote')
    .setExecutors(proxies.map(({ url }) => url), token).set('spark.task.maxFailures', '2'));
  t.after(async () => {
    await context.stop();
    await Promise.all(proxies.map((proxy) => proxy.close()));
    await worker.close();
  });
  assert.deepEqual(await context.parallelize([42], 1).collect(), [42]);
  assert.deepEqual(attempts.map(({ attempt }) => attempt), [0, 1]);
  assert.notEqual(attempts[0].worker, attempts[1].worker);
});

test('remote task deadlines respect the retry limit and validate configuration', async (t) => {
  const attempts = [];
  const proxy = await proxyWorker('http://127.0.0.1:1', 0, attempts);
  const context = new SparkContext(new SparkConf({ taskTimeoutMs: 1000 }).setMaster('remote')
    .setExecutors([proxy.url], token).set('spark.task.maxFailures', '1'));
  t.after(async () => { await context.stop(); await proxy.close(); });
  await assert.rejects(context.parallelize([1], 1).collect(), {
    code: 'TASK_FAILED', message: /deadline for task/,
  });
  assert.equal(attempts.length, 1);
  assert.throws(() => new SparkContext(new SparkConf({ taskTimeoutMs: -1 })), /timeout/);
  assert.throws(() => new SparkContext(new SparkConf({ taskTimeoutMs: 2_147_483_648 })), /timeout/);
  const unlimited = new SparkContext(new SparkConf({ taskTimeoutMs: 0 }));
  await unlimited.stop();
});
