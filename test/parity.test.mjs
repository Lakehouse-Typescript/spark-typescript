import assert from 'node:assert/strict';
import test from 'node:test';
import { inspect } from 'node:util';

import { SparkConf, SparkContext, SparkWorkerServer } from '../dist/index.js';

const token = 'spark-parity-test-token-0123456789';
const unordered = (rows) => rows.map((row) => inspect(row, { sorted: true })).sort();

test('seeded RDD operations agree in local and worker execution', async () => {
  const workers = await Promise.all([0, 1].map(() =>
    SparkWorkerServer.start({ authToken: token })));
  const local = new SparkContext(new SparkConf().setMaster('local[2]'));
  const remote = new SparkContext(new SparkConf()
    .setMaster('remote')
    .setExecutors(workers.map((worker) => worker.url), token));
  try {
    for (let seed = 1; seed <= 4; seed += 1) {
      let state = seed;
      const random = () => {
        state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
        return state % 11 - 5;
      };
      const values = Array.from({ length: 15 }, random);
      const other = Array.from({ length: 9 }, random);
      const operations = [
        ['map and filter', async (context) => context.parallelize(values, 3)
          .map(context.task((value) => value * 2))
          .filter(context.task((value) => value > 0)).collect()],
        ['flatMap', async (context) => context.parallelize(values, 3)
          .flatMap(context.task((value) => [value, -value])).collect()],
        ['coalesce', async (context) => context.parallelize(values, 4)
          .coalesce(2).collectPartitions()],
        ['repartition', async (context) => context.parallelize(values, 3)
          .repartition(4).collectPartitions()],
        ['repartition uneven inputs', async (context) => context.parallelize(values, 4)
          .filter(context.task((value) => value > 0))
          .repartition(5).collectPartitions()],
        ['repartition expanded inputs', async (context) => context.parallelize(values, 4)
          .flatMap(context.task((value) => value > 0 ? [value, value] : []))
          .repartition(3).collectPartitions()],
        ['distinct', async (context) => unordered(await context.parallelize(values, 3)
          .distinct(3).collect())],
        ['subtract', async (context) => unordered(await context.parallelize(values, 3)
          .subtract(context.parallelize(other, 2), 3).collect())],
        ['intersection', async (context) => unordered(await context.parallelize(values, 3)
          .intersection(context.parallelize(other, 2), 3).collect())],
        ['zipWithIndex', async (context) => context.parallelize(values, 3)
          .zipWithIndex().collect()],
        ['sample', async (context) => context.parallelize(values, 3)
          .sample(true, 0.8, seed).collect()],
        ['randomSplit', async (context) => Promise.all(context.parallelize(values, 3)
          .randomSplit([1, 2, 1], seed).map((part) => part.collect()))],
        ['takeSample', async (context) => context.parallelize(values, 3)
          .takeSample(false, 7, seed)],
        ['takeSample with replacement', async (context) => context.parallelize(values, 3)
          .takeSample(true, 20, seed)],
      ];
      for (const method of [
        'groupByKey', 'reduceByKey', 'join', 'leftOuterJoin', 'rightOuterJoin',
        'fullOuterJoin', 'cogroup', 'subtractByKey',
      ]) {
        operations.push([method, async (context) => {
          const left = context.parallelizePairs(values.map((value, index) => [value, index]), 3);
          const right = context.parallelizePairs(other.map((value, index) => [value, index + 20]), 2);
          const result = method === 'reduceByKey'
            ? left.reduceByKey(context.task((a, b) => a + b), 3)
            : method === 'groupByKey' ? left.groupByKey(3) : left[method](right, 3);
          return unordered(await result.collect());
        }]);
      }
      for (const [name, run] of operations) {
        const [localResult, remoteResult] = await Promise.all([run(local), run(remote)]);
        assert.deepEqual(remoteResult, localResult, `${name}, seed ${seed}`);
      }
    }
  } finally {
    await Promise.all([local.stop(), remote.stop()]);
    await Promise.all(workers.map((worker) => worker.close()));
  }
});
