import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { randomUUID } from 'node:crypto';
import { SparkConf, SparkContext, SparkWorkerServer } from '../dist/index.js';
import { SparkSession } from '../dist/sql.js';

const load = path => import(pathToFileURL(resolve(process.argv[2] ?? '../kafka-platform', path)).href);
const { KafkaClient } = await load('dist/client/kafka-client.js');
const { formatKafkaStorage } = await load('dist/storage/storage-format.js');
const { createTestBrokerServer } = await load('test/fixtures/broker-test-harness.mjs');
const { controllerTestTls } = await load('test/fixtures/controller-tls.mjs');
const root = await mkdtemp(join(tmpdir(), 'spark-kafka-'));
const spark = new SparkSession();
let client, broker;
try {
  const listener = createServer();
  await new Promise((ok, fail) => listener.once('error', fail).listen(0, '127.0.0.1', ok));
  const {port} = listener.address();
  await new Promise((ok, fail) => listener.close(error => error ? fail(error) : ok()));
  const logDirectory = join(root, 'broker');
  await formatKafkaStorage({logDirectory, clusterId: 'AQEBAQEBAQEBAQEBAQEBAQ', nodeId: 1,
    controllerEndpoint: {name: 'CONTROLLER', host: '127.0.0.1', port}});
  broker = createTestBrokerServer({host: '127.0.0.1', controllerBindHost: '127.0.0.1',
    port: 0, logDirectory, controllerTls: controllerTestTls, controlledShutdownEnable: false});
  const address = await broker.start();
  client = new KafkaClient({brokers: [address.host + ':' + address.port]});
  const topic = 'orders';
  const created = await client.createTopics({topics: [{name: topic, numPartitions: 2, replicationFactor: 1}]});
  assert.equal(created.topics[0].errorCode, 0);
  const frame = spark.read.kafka({client, topic, batchSize: 1});
  await client.send({topic, messages: [{partition: 0, value: 'a'}, {partition: 1, value: 'b'}]});
  assert.equal(await frame.count(), 2n);
  await client.send({topic, messages: [{partition: 0, value: 'c'}]});
  assert.equal(await frame.count(), 3n);
  const pinned = spark.read.kafka({client, topic, startingOffsets: {0: 1n, 1: 0n}, endingOffsets: {0: 2n, 1: 0n}});
  const rows = await pinned.collect();
  assert.equal(rows.length, 1);
  assert.deepEqual(rows[0].slice(2, 5), [topic, 0, 1n]);
  assert.equal(new TextDecoder().decode(rows[0][1].bytes), 'c');
  const authToken = randomUUID();
  const workers = [];
  const clients = [];
  let context;
  try {
    for (let i = 0; i < 2; i++) {
      const reader = new KafkaClient({brokers: [address.host + ':' + address.port]});
      clients.push(reader);
      workers.push(await SparkWorkerServer.start({authToken, kafkaClients: {events: reader}}));
    }
    context = new SparkContext(new SparkConf().setMaster('remote').set('spark.default.parallelism', '2')
      .setExecutors(workers.map(worker => worker.url), authToken));
    const remote = new SparkSession(context);
    const distributed = remote.read.kafka({client, topic, workerClient: 'events', batchSize: 1});
    const result = await distributed.collect();
    assert.deepEqual(result.map(row => new TextDecoder().decode(row[1].bytes)).sort(), ['a', 'b', 'c']);
    assert.deepEqual(result.map(row => row.slice(3, 5)).sort(), [[0, 0n], [0, 1n], [1, 0n]]);
  } finally {
    await context?.stop();
    await Promise.all(workers.map(worker => worker.close()));
    for (const reader of clients) reader.disconnect();
  }
  console.log('Kafka driver and worker batch reads passed');
} finally {
  await spark.stop();
  client?.disconnect();
  await broker?.close();
  await rm(root, {recursive: true, force: true});
}
