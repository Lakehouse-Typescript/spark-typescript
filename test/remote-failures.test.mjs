import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

import { RDD, SparkConf, SparkContext, SparkWorkerServer } from '../dist/index.js';
import { INTERNAL_FACTORY_TOKEN } from '../dist/internal.js';

const token = 'local-plan-test-token';

test('remote transformations report unavailable input plans', async (t) => {
  const worker = await SparkWorkerServer.start({ authToken: token });
  const context = new SparkContext(new SparkConf().setMaster('remote')
    .setExecutors([worker.url], token).set('spark.task.maxFailures', '1'));
  t.after(async () => { await context.stop(); await worker.close(); });
  const broken = context.parallelize([1], 1);
  broken._remotePlanFor = async () => undefined;
  const other = context.parallelize([2], 1);
  const mapper = context.task(async function* (left) { yield* left; });
  const operations = [
    () => broken.pipe([process.execPath]).collect(), () => broken.coalesce(1).collect(),
    () => broken.union(other).collect(), () => broken.cartesian(other).collect(),
    () => broken.zip(other).collect(), () => broken.zipPartitions(other, mapper).collect(),
    () => broken.zipWithIndex().collect(), () => broken.zipWithUniqueId().collect(),
    () => broken.sample(false, 1, 1).collect(), () => broken.randomSplit([1], 1)[0].collect(),
    () => broken.takeOrdered(1), () => broken.collect(),
  ];
  for (const run of operations) await assert.rejects(run(), { code: 'UNSUPPORTED_OPERATION' });
  const pairs = context.parallelizePairs([['a', 1]], 1);
  pairs._remotePlanFor = async () => undefined;
  for (const run of [
    () => pairs.sampleByKey(false, new Map([['a', 1]]), 1).collect(),
    () => pairs.sampleByKeyExact(false, new Map([['a', 1]]), 1).collect(),
    () => pairs.lookup('a'),
  ]) await assert.rejects(run());
  assert.throws(() => broken.pipe([process.execPath], { printPipeContext() {} }), /Wrap remote pipe/);
  assert.throws(() => broken.pipe([process.execPath], { printRDDElement() {} }), /Wrap remote pipe/);
  assert.throws(() => broken.zipPartitions(other, () => []), /Wrap remote task/);
  assert.throws(() => pairs.sortByKey(true, 1, () => 0), /Wrap custom remote comparators/);
  assert.throws(() => pairs.repartitionAndSortWithinPartitions(1, () => 0), /partitioners/);
  const shuffle = context._remoteShufflePlanProvider(other, 1);
  await assert.rejects(shuffle(-1, {}), { code: 'INVALID_ARGUMENT' });
});

test('RDD construction, partition access and checkpoint transitions validate state', async (t) => {
  const context = new SparkContext(new SparkConf().setMaster('local'));
  const directory = await mkdtemp(join(tmpdir(), 'spark-checkpoint-state-'));
  t.after(async () => { await context.stop(); await rm(directory, { recursive: true, force: true }); });
  assert.throws(() => RDD._create(INTERNAL_FACTORY_TOKEN, {
    context, id: 0, name: 'invalid', numPartitions: -1, dependencies: [],
    computePartition: async function* () {},
  }), { code: 'INVALID_ARGUMENT' });
  const rdd = context.parallelize([1], 1);
  const evaluation = { signal: new AbortController().signal };
  await assert.rejects(rdd.computePartition(-1, evaluation).next(), { code: 'INVALID_ARGUMENT' });
  assert.equal(rdd._checkpointFilePath(), undefined);
  await rdd.collect();
  assert.throws(() => rdd.checkpoint(), /before an RDD is evaluated/);
  context.setCheckpointDir(directory);
  const checkpointed = context.parallelize([2], 1);
  checkpointed.checkpoint();
  await checkpointed.collect();
  assert.equal(checkpointed._checkpointFilePath(), checkpointed.getCheckpointFile());
  checkpointed.checkpoint();
});
