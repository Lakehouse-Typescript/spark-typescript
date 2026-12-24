import assert from 'node:assert/strict';
import test from 'node:test';
import { SparkSession } from 'spark-typescript/sql';

test('workers read pinned Kafka ranges with private clients and projected columns', async t => {
  const { SparkConf, SparkContext, SparkWorkerServer } = await import('spark-typescript');
  const { randomUUID } = await import('node:crypto');
  const authToken = randomUUID();
  const workers = [];
  const visits = [];
  let closed = 0;
  let sc;
  t.after(async () => {
    await sc?.stop();
    await Promise.all(workers.map(worker => worker.close()));
  });
  for (let id = 0; id < 2; id++) {
    const client = {
      consumer() {
        let target;
        return {
          async assign([partition]) { target = partition; },
          async seek(_, start) { assert.equal(start, 4n); },
          async poll() {
            visits.push([id, target.partition]);
            return [4n, 6n, 7n].map(offset => ({
              ...target, offset, get value() { throw new Error('unexpected value projection'); },
            }));
          },
          async close() { closed++; },
        };
      },
    };
    workers.push(await SparkWorkerServer.start({authToken, kafkaClients: {events: client}}));
  }
  sc = new SparkContext(new SparkConf().setMaster('remote').set('spark.default.parallelism', '2')
    .setExecutors(workers.map(worker => worker.url), authToken));
  const spark = new SparkSession(sc);
  const client = {
    admin: {topics: {async fetchOffsetBounds() {
      return [0, 1, 2, 3].map(partition => ({partition, low: 4n, high: partition === 3 ? 4n : 7n}));
    }}},
    consumer() { assert.fail('driver should only plan offsets'); },
  };
  const frame = spark.read.kafka({client, topic: 'orders', workerClient: 'events', batchSize: 1});
  const rows = await frame.select('partition', '`offset`').collect();
  assert.deepEqual(rows.sort(), [[0, 4n], [0, 6n], [1, 4n], [1, 6n], [2, 4n], [2, 6n]]);
  assert.equal(new Set(visits.map(([id]) => id)).size, 2);
  assert.equal(closed, 3);
  assert.deepEqual(await frame.agg('COUNT(*) AS n').collect(), [[6n]]);
  assert.equal(closed, 6);
});
