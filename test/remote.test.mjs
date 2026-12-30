import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { deserialize, serialize } from 'node:v8';
import test from 'node:test';

import {
  SparkConf,
  SparkContext,
  SparkWorkerServer,
  TaskContext,
  defaultPartition,
} from '../dist/index.js';
import { SparkSession } from '../dist/sql.js';

const authToken = 'spark-worker-test-token-0123456789';

async function withRemoteContext(run, workerCount = 2) {
  const workers = await Promise.all(Array.from(
    { length: workerCount },
    () => SparkWorkerServer.start({ authToken }),
  ));
  const context = new SparkContext(
    new SparkConf()
      .setMaster('remote')
      .setExecutors(workers.map((worker) => worker.url), authToken),
  );
  try {
    return await run(context, workers);
  } finally {
    await context.stop();
    await Promise.all(workers.map((worker) => worker.close()));
  }
}

test('remote workers execute captured transformations and pair RDD operations', async () => {
  await withRemoteContext(async (context, workers) => {
    const multiplier = 3;
    const scaled = context.task((value) => value * multiplier, { multiplier });
    const mutableCapture = { multiplier: 2 };
    const capturedObject = context.task(
      (value) => value * settings.multiplier,
      { settings: mutableCapture },
    );
    mutableCapture.multiplier = 50;
    const keepEven = context.task((value) => value % 2 === 0);
    const expand = context.task((value) => [value, value + 1]);
    const values = await context.parallelize([1, 2, 3, 4], 4)
      .map(scaled)
      .filter(keepEven)
      .flatMap(expand)
      .collect();
    assert.deepEqual(values, [6, 7, 12, 13]);
    assert.deepEqual(workers.map((worker) => worker.completedTaskCount), [2, 2]);
    assert.deepEqual(
      await context.parallelize([1, 2], 2).map(capturedObject).collect(),
      [2, 4],
    );
    const richValue = {
      id: 9n,
      createdAt: new Date('2026-12-13T12:00:00.000Z'),
      attributes: new Map([['region', 'north']]),
    };
    assert.deepEqual(
      await context.parallelize([richValue], 1)
        .map(context.task((value) => value))
        .collect(),
      [richValue],
    );
    const lookupSource = new Map([['a', 10], ['b', 20]]);
    const lookup = context.broadcast(lookupSource);
    lookupSource.set('c', 30);
    const lookupValue = context.task(
      (key) => lookup.value.get(key),
      { lookup },
    );
    assert.deepEqual(
      await context.parallelize(['b', 'a', 'c'], 3).map(lookupValue).collect(),
      [20, 10, undefined],
    );
    assert.deepEqual(workers.map((worker) => worker.cachedBroadcastCount), [1, 1]);
    assert.deepEqual(workers.map((worker) => worker.broadcastUploadCount), [1, 1]);
    assert.deepEqual(
      await context.parallelize(['a', 'b'], 2).map(lookupValue).collect(),
      [10, 20],
    );
    assert.deepEqual(workers.map((worker) => worker.broadcastUploadCount), [1, 1]);
    lookup.destroy();
    for (let attempt = 0; attempt < 100 &&
      workers.some((worker) => worker.cachedBroadcastCount !== 0); attempt += 1) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    assert.deepEqual(workers.map((worker) => worker.cachedBroadcastCount), [0, 0]);
    assert.throws(
      () => context.task((key) => lookup.value.get(key), { lookup }),
      /broadcasts created by this SparkContext/,
    );

    const double = context.task((value) => value * 2);
    const includeNegative = context.task((value) => [value, -value]);
    const pairs = await context.parallelizePairs([
      ['a', 2],
      ['b', 3],
      ['a', 4],
    ], 2)
      .mapValues(double)
      .flatMapValues(includeNegative)
      .collect();
    assert.deepEqual(pairs, [
      ['a', 4],
      ['a', -4],
      ['b', 6],
      ['b', -6],
      ['a', 8],
      ['a', -8],
    ]);
    assert.deepEqual(
      await context.parallelizePairs([['x', 1], ['y', 2]], 2).keys().collect(),
      ['x', 'y'],
    );
    assert.deepEqual(
      await context.parallelizePairs([['x', 1], ['y', 2]], 2).values().glom().collect(),
      [[1], [2]],
    );

    const annotate = context.task(async (partitionId, partition) => {
      const result = [];
      for await (const value of partition) result.push([partitionId, value]);
      return result;
    });
    assert.deepEqual(
      await context.range(10n, 14n, 1n, 2)
        .mapPartitionsWithIndex(annotate)
        .collect(),
      [[0, 10n], [0, 11n], [1, 12n], [1, 13n]],
    );
  });
});

test('Spark SQL queries remote RDD-backed DataFrames', async () => {
  await withRemoteContext(async (context, workers) => {
    const spark = new SparkSession(context);
    const people = spark.createDataFrame(
      context.parallelize([
        [1, 'User01'],
        [2, 'User01'],
        [3, 'User14'],
      ], 2),
      [
        { name: 'id', type: 'integer' },
        { name: 'name', type: 'string' },
      ],
      'remote_people',
    );

    assert.deepEqual(
      await spark.sql(
        'SELECT name, COUNT(*) AS total FROM remote_people GROUP BY name ORDER BY name',
      ).collect(),
      [['User01', 2n], ['User14', 1n]],
    );
    assert.ok(workers.some((worker) => worker.completedTaskCount > 0));
  });
});

test('remote contexts require registered callbacks and coordinate shuffle stages', async () => {
  await withRemoteContext(async (context) => {
    assert.throws(
      () => context.parallelize([1], 1).map((value) => value + 1),
      /Wrap remote task callbacks with SparkContext\.task\(\)/,
    );
    const addOne = context.task((value) => value + 1);
    assert.deepEqual(
      (await context.parallelize([1, 2, 3, 4], 2)
        .repartition(2)
        .map(addOne)
        .collect()).sort((left, right) => left - right),
      [2, 3, 4, 5],
    );
    assert.deepEqual(
      await context.union([
        context.parallelize([1, 2], 1),
        context.parallelize([3, 4], 1),
      ]).map(addOne).collect(),
      [2, 3, 4, 5],
    );
    assert.deepEqual(
      (await context.parallelize([1, 2, 3], 2).sample(false, 1, 7).collect())
        .sort((left, right) => left - right),
      [1, 2, 3],
    );
    assert.deepEqual(
      (await context.parallelize([2, 1, 2, 3, 1], 3).distinct(2).collect())
        .sort((left, right) => left - right),
      [1, 2, 3],
    );
    const customPartitioner = context.task((key) => key === 'a' ? 0 : 1);
    const compareKeys = context.task((left, right) => left.localeCompare(right));
    assert.deepEqual(
      await context.parallelizePairs([
        ['c', 1], ['a', 2], ['b', 3], ['a', 4],
      ], 3)
        .repartitionAndSortWithinPartitions(2, customPartitioner, true, compareKeys)
        .glom()
        .collect(),
      [
        [['a', 2], ['a', 4]],
        [['b', 3], ['c', 1]],
      ],
    );
    const defaultSorted = await context.parallelizePairs([
      ['z', 1], ['a', 2], ['m', 3], ['b', 4],
    ], 3).repartitionAndSortWithinPartitions(2).glom().collect();
    for (const partition of defaultSorted) {
      assert.deepEqual(
        partition.map(([key]) => key),
        partition.map(([key]) => key).toSorted(),
      );
    }
    assert.throws(
      () => context.parallelizePairs([['a', 1]], 1)
        .repartitionAndSortWithinPartitions(1, (key) => 0),
      /Wrap custom remote partitioners with SparkContext\.task\(\)/,
    );
    const double = context.task((value) => value * 2);
    const addCounts = context.task((left, right) => left + right);
    assert.deepEqual(
      (await context.parallelizePairs([
        ['a', 1], ['b', 3], ['a', 4],
      ], 3)
        .reduceByKey(addCounts, 2)
        .mapValues(double)
        .collect()).sort(([left], [right]) => left.localeCompare(right)),
      [['a', 10], ['b', 6]],
    );
    const addPair = context.task(([left, right]) => left + right);
    const joined = await context.parallelizePairs([['a', 1], ['b', 2]], 2)
      .join(context.parallelizePairs([['a', 10], ['b', 20]], 2))
      .mapValues(addPair)
      .collect();
    assert.deepEqual(
      joined.sort(([left], [right]) => left.localeCompare(right)),
      [['a', 11], ['b', 22]],
    );
    assert.throws(
      () => context.task((value) => value, { helper: () => 1 }),
      /captures must be serializable/,
    );
    assert.throws(
      () => context.parallelize([() => 1], 1),
      /parallelize\(\) values must be serializable/,
    );
  });

  assert.throws(
    () => new SparkContext(new SparkConf({
      master: 'remote',
      executorUrls: ['http://worker:password@localhost/?token=private'],
      executorToken: authToken,
    })),
    (error) => error.code === 'INVALID_ARGUMENT' &&
      !error.message.includes('password') && !error.message.includes('private'),
  );
});

test('remote zipWithIndex counts preceding partitions and assigns indices on workers', async () => {
  await withRemoteContext(async (context, [worker]) => {
    const repeatPartition = context.task(async function* (partitionId) {
      for (let index = 0; index <= partitionId; index += 1) yield partitionId;
    });
    const rows = context.range(0n, 3n, 1n, 3)
      .mapPartitionsWithIndex(repeatPartition);
    const startTaskCount = worker.completedTaskCount;

    assert.deepEqual(await rows.zipWithIndex().collect(), [
      [0, 0n],
      [1, 1n], [1, 2n],
      [2, 3n], [2, 4n], [2, 5n],
    ]);
    assert.equal(worker.completedTaskCount - startTaskCount, 5);
  }, 1);
});

test('remote zipWithIndex skips the count pass for a single partition', async () => {
  await withRemoteContext(async (context) => {
    const evaluations = context.longAccumulator('evaluations');
    const track = context.task((value) => {
      evaluations.add(1n);
      return value;
    }, { evaluations });
    const values = context.parallelize([4, 5], 1).map(track);
    assert.deepEqual(await values.zipWithIndex().collect(), [[4, 0n], [5, 1n]]);
    assert.equal(evaluations.value(), 2n);
  }, 1);
});

test('remote zipWithUniqueId assigns partition-strided ids without a count job', async () => {
  await withRemoteContext(async (context, [worker]) => {
    const repeatPartition = context.task(async function* (partitionId) {
      for (let index = 0; index <= partitionId; index += 1) yield partitionId;
    });
    const rows = context.range(0n, 3n, 1n, 3)
      .mapPartitionsWithIndex(repeatPartition);
    const startTaskCount = worker.completedTaskCount;

    assert.deepEqual(await rows.zipWithUniqueId().collect(), [
      [0, 0n],
      [1, 1n], [1, 4n],
      [2, 2n], [2, 5n], [2, 8n],
    ]);
    assert.equal(worker.completedTaskCount - startTaskCount, 3);
  }, 1);
});

test('remote sample matches seeded local partition sampling on workers', async () => {
  await withRemoteContext(async (context, [worker]) => {
    const localContext = new SparkContext(new SparkConf().setMaster('local[1]'));
    try {
      const remoteInput = context.range(0n, 61n, 1n, 4);
      const localInput = localContext.range(0n, 61n, 1n, 4);
      const startTaskCount = worker.completedTaskCount;

      assert.deepEqual(
        await remoteInput.sample(false, 0.37, 12345).collect(),
        await localInput.sample(false, 0.37, 12345).collect(),
      );
      assert.deepEqual(
        await remoteInput.sample(true, 0.72, 12345).collect(),
        await localInput.sample(true, 0.72, 12345).collect(),
      );
      assert.equal(worker.completedTaskCount - startTaskCount, 8);
    } finally {
      await localContext.stop();
    }
  }, 1);
});

test('remote randomSplit matches local seeded partition boundaries', async () => {
  await withRemoteContext(async (context, [worker]) => {
    const localContext = new SparkContext(new SparkConf().setMaster('local[1]'));
    try {
      const remoteSplits = context.range(0n, 61n, 1n, 4)
        .randomSplit([0, 1, 2, 0], -90210);
      const localSplits = localContext.range(0n, 61n, 1n, 4)
        .randomSplit([0, 1, 2, 0], -90210);
      const startTaskCount = worker.completedTaskCount;
      const results = [];

      for (let index = 0; index < remoteSplits.length; index += 1) {
        const remoteResult = await remoteSplits[index].collect();
        results.push(remoteResult);
        assert.deepEqual(remoteResult, await localSplits[index].collect());
      }
      assert.deepEqual(results[0], []);
      assert.deepEqual(results[3], []);
      assert.equal(worker.completedTaskCount - startTaskCount, 16);
    } finally {
      await localContext.stop();
    }
  }, 1);
});

test('remote union and coalesce preserve parent partition execution on workers', async () => {
  await withRemoteContext(async (context, [worker]) => {
    const annotate = context.task(async function* (partitionId, values) {
      for await (const value of values) yield [partitionId, value];
    });
    const left = context.range(0n, 4n, 1n, 2).mapPartitionsWithIndex(annotate);
    const right = context.range(10n, 14n, 1n, 2).mapPartitionsWithIndex(annotate);
    const unionTaskCount = worker.completedTaskCount;

    assert.deepEqual(await left.union(right).collect(), [
      [0, 0n], [0, 1n], [1, 2n], [1, 3n],
      [0, 10n], [0, 11n], [1, 12n], [1, 13n],
    ]);
    assert.equal(worker.completedTaskCount - unionTaskCount, 4);

    const contextUnionTasks = worker.completedTaskCount;
    assert.deepEqual(await context.union([
      context.emptyRDD(), left, context.emptyRDD(), right, context.emptyRDD(),
    ]).collect(), [
      [0, 0n], [0, 1n], [1, 2n], [1, 3n],
      [0, 10n], [0, 11n], [1, 12n], [1, 13n],
    ]);
    assert.equal(worker.completedTaskCount - contextUnionTasks, 4);

    const input = context.range(0n, 6n, 1n, 6)
      .mapPartitionsWithIndex(annotate);
    const coalesceTaskCount = worker.completedTaskCount;
    assert.deepEqual(await input.coalesce(2).collect(), [
      [0, 0n], [1, 1n], [2, 2n],
      [3, 3n], [4, 4n], [5, 5n],
    ]);
    assert.equal(worker.completedTaskCount - coalesceTaskCount, 2);
  }, 1);
});

test('remote cached partitions feed downstream worker tasks and honor unpersist', async () => {
  await withRemoteContext(async (context, [worker]) => {
    const sourceEvaluations = context.longAccumulator('remote-cache-source');
    const incrementAndCount = context.task(
      (value) => {
        sourceEvaluations.add(1);
        return value + 1n;
      },
      { sourceEvaluations },
    );
    const double = context.task((value) => value * 2n);
    const cached = context.range(0n, 4n, 1n, 4)
      .map(incrementAndCount);
    const downstream = cached.map(double);
    cached.cache();
    const firstActionTasks = worker.completedTaskCount;

    assert.deepEqual(await downstream.collect(), [2n, 4n, 6n, 8n]);
    assert.equal(sourceEvaluations.value(), 4n);
    assert.equal(worker.completedTaskCount - firstActionTasks, 8);

    const cachedActionTasks = worker.completedTaskCount;
    assert.deepEqual(await downstream.collect(), [2n, 4n, 6n, 8n]);
    assert.equal(sourceEvaluations.value(), 4n);
    assert.equal(worker.completedTaskCount - cachedActionTasks, 4);

    cached.unpersist();
    const unpersistedTasks = worker.completedTaskCount;
    assert.deepEqual(await downstream.collect(), [2n, 4n, 6n, 8n]);
    assert.equal(sourceEvaluations.value(), 8n);
    assert.equal(worker.completedTaskCount - unpersistedTasks, 4);
  }, 1);
});

test('remote descendants read checkpointed partitions after unpersist', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-remote-checkpoint-'));
  try {
    await withRemoteContext(async (context, [worker]) => {
      context.setCheckpointDir(directory);
      const sourceEvaluations = context.longAccumulator('remote-checkpoint-source');
      const incrementAndCount = context.task(
        (value) => {
          sourceEvaluations.add(1);
          return value + 1n;
        },
        { sourceEvaluations },
      );
      const checkpointed = context.range(0n, 4n, 1n, 4)
        .map(incrementAndCount)
        .cache();
      checkpointed.checkpoint();

      assert.deepEqual(await checkpointed.collect(), [1n, 2n, 3n, 4n]);
      assert.equal(checkpointed.isCheckpointed(), true);
      assert.equal(sourceEvaluations.value(), 4n);
      checkpointed.unpersist();

      const downstreamTasks = worker.completedTaskCount;
      assert.deepEqual(
        await checkpointed.map(context.task((value) => value * 2n)).collect(),
        [2n, 4n, 6n, 8n],
      );
      assert.equal(sourceEvaluations.value(), 4n);
      assert.equal(worker.completedTaskCount - downstreamTasks, 4);
    }, 1);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('remote sampleByKey matches seeded local sampling for value-equal keys', async () => {
  await withRemoteContext(async (context, [worker]) => {
    const localContext = new SparkContext(new SparkConf().setMaster('local[1]'));
    try {
      const input = [
        [{ group: 'a' }, 1], [{ group: 'a' }, 2], [{ group: 'a' }, 3],
        [{ group: 'b' }, 4], [{ group: 'b' }, 5],
        [{ group: 'c' }, 6], [{ group: 'c' }, 7],
      ];
      const fractions = new Map([
        [{ group: 'a' }, 0.62],
        [{ group: 'b' }, 1],
      ]);
      const remotePairs = context.parallelizePairs(input, 4);
      const localPairs = localContext.parallelizePairs(input, 4);
      const startTaskCount = worker.completedTaskCount;

      assert.deepEqual(
        await remotePairs.sampleByKey(false, fractions, 45).collect(),
        await localPairs.sampleByKey(false, fractions, 45).collect(),
      );
      assert.deepEqual(
        await remotePairs.sampleByKey(true, fractions, 45).collect(),
        await localPairs.sampleByKey(true, fractions, 45).collect(),
      );
      assert.equal(worker.completedTaskCount - startTaskCount, 8);
    } finally {
      await localContext.stop();
    }
  }, 1);
});

test('remote sampleByKeyExact matches local seeded picks for value-equal keys', async () => {
  await withRemoteContext(async (context, [worker]) => {
    const localContext = new SparkContext(new SparkConf().setMaster('local[1]'));
    try {
      const input = [
        [{ group: 'a' }, 1], [{ group: 'b' }, 2], [{ group: 'a' }, 3],
        [{ group: 'c' }, 4], [{ group: 'a' }, 5], [{ group: 'b' }, 6],
        [{ group: 'a' }, 7], [{ group: 'c' }, 8], [{ group: 'b' }, 9],
        [{ group: 'a' }, 10],
      ];
      const fractions = new Map([
        [{ group: 'a' }, 0.5],
        [{ group: 'b' }, 0.67],
      ]);
      const remotePairs = context.parallelizePairs(input, 4);
      const localPairs = localContext.parallelizePairs(input, 4);
      const startTaskCount = worker.completedTaskCount;

      assert.deepEqual(
        await remotePairs.sampleByKeyExact(false, fractions, 19).collect(),
        await localPairs.sampleByKeyExact(false, fractions, 19).collect(),
      );
      const replacementFractions = new Map([
        [{ group: 'a' }, 1.4],
        [{ group: 'b' }, 0.5],
      ]);
      assert.deepEqual(
        await remotePairs.sampleByKeyExact(true, replacementFractions, 23).collect(),
        await localPairs.sampleByKeyExact(true, replacementFractions, 23).collect(),
      );
      assert.equal(worker.completedTaskCount - startTaskCount, 16);
    } finally {
      await localContext.stop();
    }
  }, 1);
});

test('remote takeSample selects on workers and matches local seeded results', async () => {
  await withRemoteContext(async (context, [worker]) => {
    const localContext = new SparkContext(new SparkConf().setMaster('local[1]'));
    try {
      const input = Array.from({ length: 10 }, (_, index) => index);
      const scanned = context.longAccumulator('takeSample scanned rows');
      const trackScan = context.task((value) => {
        scanned.add(1);
        return value;
      }, { scanned });
      const remoteSource = context.parallelize(input, 4).map(trackScan);
      const localSource = localContext.parallelize(input, 4);
      const startTaskCount = worker.completedTaskCount;

      assert.deepEqual(
        await remoteSource.takeSample(false, 5, 129),
        await localSource.takeSample(false, 5, 129),
      );
      assert.equal(scanned.value(), 20n);
      scanned.reset();
      assert.deepEqual(
        await remoteSource.takeSample(true, 20, 81),
        await localSource.takeSample(true, 20, 81),
      );
      assert.equal(scanned.value(), 20n);
      scanned.reset();
      assert.deepEqual(
        await remoteSource.takeSample(false, 20, 1),
        await localSource.takeSample(false, 20, 1),
      );
      assert.equal(scanned.value(), 20n);
      assert.deepEqual(await context.emptyRDD().takeSample(true, 5, 1), []);
      assert.equal(worker.completedTaskCount - startTaskCount, 24);

      for (const execution of [localContext, context]) {
        const descending = execution.range(10, -6, -3, 4);
        assert.deepEqual(await descending.takeSample(false, 9, 12345), [4, -2, 1, -5, 10, 7]);
        assert.deepEqual(await descending.takeSample(true, 9, 12345), [10, 7, 1, -5, 7, 7, 10, -5, -5]);
        assert.deepEqual(await execution.range(0, 0).takeSample(false, 1, 1), []);
        const end = (1n << 70n) + 7n;
        const huge = execution.range(7n, end, 4n, 2);
        const sample = await huge.takeSample(true, 10, 12345, { signal: AbortSignal.timeout(5000) });
        assert.equal(sample.length, 10);
        assert.ok(sample.every(x => x >= 7n && x < end && (x - 7n) % 4n === 0n));
        await assert.rejects(execution.range(0, 1_000_000, 1, 2)
          .takeSample(false, 2, 12, { signal: AbortSignal.timeout(15) }), { name: 'TimeoutError' });
      }
    } finally {
      await localContext.stop();
    }
  }, 1);
});

test('remote lookup filters value-equal keys on workers', async () => {
  await withRemoteContext(async (context, [worker]) => {
    const pairs = context.parallelizePairs([
      [{ region: 'north' }, 1],
      [{ region: 'south' }, 2],
      [{ region: 'north' }, 3],
    ], 3);
    const startTaskCount = worker.completedTaskCount;

    assert.deepEqual(await pairs.lookup({ region: 'north' }), [1, 3]);
    assert.equal(worker.completedTaskCount - startTaskCount, 3);
  }, 1);
});

test('remote countByValue combines value-equal object keys with a worker shuffle', async () => {
  await withRemoteContext(async (context, [worker]) => {
    const values = context.parallelize([
      { region: 'north' },
      { region: 'south' },
      { region: 'north' },
      { region: 'north' },
    ], 3);
    const startTaskCount = worker.completedTaskCount;

    const counts = await values.countByValue();
    assert.deepEqual(
      [...counts].map(([key, count]) => [key.region, count])
        .sort(([left], [right]) => left.localeCompare(right)),
      [['north', 3n], ['south', 1n]],
    );
    assert.equal(worker.completedTaskCount - startTaskCount, 6);
  }, 1);
});

test('remote countByKey groups value-equal keys on workers', async () => {
  await withRemoteContext(async (context, [worker]) => {
    const startTaskCount = worker.completedTaskCount;
    const counts = await context.parallelizePairs([
      [{ region: 'north' }, 1],
      [{ region: 'south' }, 2],
      [{ region: 'north' }, 3],
    ], 3).countByKey();
    assert.deepEqual(
      [...counts].map(([key, count]) => [key.region, count])
        .sort(([left], [right]) => left.localeCompare(right)),
      [['north', 2n], ['south', 1n]],
    );
    assert.equal(worker.completedTaskCount - startTaskCount, 6);
  }, 1);
});

test('remote groupByKey combines values across worker partitions', async () => {
  await withRemoteContext(async (context) => {
    const size = 3_000;
    const groups = await context.range(0, size, 1, 4)
      .mapToPair(context.task((value) => ['key', value]))
      .groupByKey(2)
      .collect();
    assert.equal(groups.length, 1);
    assert.equal(groups[0][1].length, size);
    assert.equal(groups[0][1][0], 0);
    assert.equal(groups[0][1].at(-1), size - 1);
  }, 1);
});

test('remote file RDDs read whole files from the driver filesystem', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-remote-files-'));
  try {
    const first = join(directory, 'a.txt');
    const second = join(directory, 'b.txt');
    await Promise.all([writeFile(first, 'alpha'), writeFile(second, 'beta')]);
    await withRemoteContext(async (context, [worker]) => {
      const startTaskCount = worker.completedTaskCount;
      assert.deepEqual(await context.wholeTextFiles(directory, 2).collect(), [
        [first, 'alpha'], [second, 'beta'],
      ]);
      const binary = await context.binaryFiles(directory, 2).collect();
      assert.deepEqual(binary.map(([path, bytes]) => [path, [...bytes]]), [
        [first, [...Buffer.from('alpha')]], [second, [...Buffer.from('beta')]],
      ]);
      assert.equal(worker.completedTaskCount - startTaskCount, 4);
    }, 1);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('remote collectAsMap uses value equality for serializable keys', async () => {
  await withRemoteContext(async (context) => {
    const result = await context.parallelizePairs([
      [{ region: 'north' }, 1],
      [{ region: 'south' }, 2],
      [{ region: 'north' }, 3],
    ], 3).collectAsMap();
    assert.deepEqual([...result], [[{ region: 'north' }, 3], [{ region: 'south' }, 2]]);
  });
});

test('remote reducers and aggregate sequence functions produce partition partials', async () => {
  await withRemoteContext(async (context, workers) => {
    const values = context.parallelize([1, 2, 3, 4, 5, 6, 7, 8], 4);
    const add = context.task((left, right) => left + right);
    const sequence = context.task((total, value) => {
      TaskContext.get().signal.throwIfAborted();
      return total + value;
    });
    const combine = (left, right) => left + right;
    const startTaskCount = workers.reduce(
      (total, worker) => total + worker.completedTaskCount,
      0,
    );

    assert.equal(await values.reduce(add), 36);
    assert.equal(await values.treeReduce(add, 3), 36);
    assert.equal(await values.aggregate(0, sequence, combine), 36);
    assert.equal(await values.fold(10, add), 86);
    assert.equal(await values.treeAggregate(0, sequence, combine, 3), 36);
    assert.equal(
      workers.reduce((total, worker) => total + worker.completedTaskCount, 0) -
        startTaskCount,
      20,
    );
  });
});

test('remote count aggregates expanded partition results on workers', async () => {
  await withRemoteContext(async (context, [worker]) => {
    const expand = context.task((value) => Array.from({ length: value }, () => value));
    const values = context.parallelize([1, 2, 3, 4], 4).flatMap(expand);
    const startTaskCount = worker.completedTaskCount;

    assert.equal(await values.count(), 10n);
    assert.equal(worker.completedTaskCount - startTaskCount, 4);
    assert.equal(await context.parallelize([], 3).count(), 0n);
  }, 1);
});

test('remote take stops evaluating a partition when its quota is met', async () => {
  await withRemoteContext(async (context) => {
    const visited = context.longAccumulator('remote-take-visited');
    const recordVisit = context.task((value) => {
      visited.add(1n);
      return value;
    }, { visited });

    assert.deepEqual(
      await context.parallelize([1, 2, 3, 4, 5], 2).map(recordVisit).take(2),
      [1, 2],
    );
    assert.equal(visited.count(), 2n);
  }, 1);
});

test('remote ordered actions merge bounded worker candidates', async () => {
  await withRemoteContext(async (context, workers) => {
    const values = context.parallelize([10, 3, 8, 1, 9, 2, 7, 4, 6, 5], 4);
    const compareScore = context.task((left, right) => left.score - right.score);
    const scored = context.parallelize([
      { score: 4 }, { score: 1 }, { score: 3 }, { score: 2 },
    ], 2);
    const startTaskCount = workers.reduce(
      (total, worker) => total + worker.completedTaskCount,
      0,
    );

    assert.deepEqual(await values.takeOrdered(3), [1, 2, 3]);
    assert.deepEqual(await values.top(3), [10, 9, 8]);
    assert.equal(await values.min(), 1);
    assert.equal(await values.max(), 10);
    assert.deepEqual(
      await scored.takeOrdered(2, compareScore),
      [{ score: 1 }, { score: 2 }],
    );
    assert.equal(
      workers.reduce((total, worker) => total + worker.completedTaskCount, 0) -
        startTaskCount,
      18,
    );
  });
});

test('ordered actions honor comparators for undefined values in both execution modes', async () => {
  await withRemoteContext(async (remote) => {
    const local = new SparkContext(new SparkConf().setMaster('local[2]'));
    try {
      for (const context of [local, remote]) {
        const values = context.parallelize([3, undefined, null, 2, 1], 2);
        assert.deepEqual(await values.takeOrdered(5), [null, undefined, 1, 2, 3]);
        assert.deepEqual(await values.top(5), [3, 2, 1, undefined, null]);
        const descending = context.task((left, right) => {
          if (left === undefined) return right === undefined ? 0 : -1;
          if (right === undefined) return 1;
          return right - left;
        });
        assert.deepEqual(
          await context.parallelize([1, undefined, 3, 2], 2).takeOrdered(4, descending),
          [undefined, 3, 2, 1],
        );
        assert.deepEqual(
          await context.parallelizePairs([[undefined, 'u'], [3, '3'], [null, 'n'], [1, '1']], 2)
            .sortByKey(true, 2).keys().collect(),
          [null, undefined, 1, 3],
        );
      }
    } finally {
      await local.stop();
    }
  });
});

test('default ordering stays consistent across mixed types and worker partitions', async () => {
  await withRemoteContext(async (remote) => {
    const local = new SparkContext(new SparkConf().setMaster('local[2]'));
    const expected = [null, undefined, false, true, -2, 2, 10, 1n, '11', '2', new Date(0)];
    const inputs = [
      [...expected].reverse(),
      [...expected.slice(4), ...expected.slice(0, 4)],
    ];
    try {
      for (const context of [local, remote]) {
        for (const input of inputs) {
          assert.deepEqual(await context.parallelize(input, 3).takeOrdered(input.length), expected);
          assert.deepEqual(
            await context.parallelizePairs(input.map((value) => [value, true]), 3)
              .sortByKey(true, 3).keys().collect(),
            expected,
          );
        }
      }
    } finally {
      await local.stop();
    }
  });
});

test('remote pipe runs worker commands with task-wrapped callbacks and broadcasts', async () => {
  await withRemoteContext(async (context, [worker]) => {
    const prefix = context.broadcast('>');
    const printElement = context.task(
      async (value, writeLine) => writeLine(`${prefix.value}${value.toUpperCase()}`),
      { prefix },
    );
    const input = context.parallelize(['user01', 'user14', 'linus'], 2);
    const startTaskCount = worker.completedTaskCount;

    assert.deepEqual(
      await input.pipe([
        process.execPath,
        '-e',
        'process.stdin.pipe(process.stdout)',
      ], { printRDDElement: printElement, bufferSize: 1 }).collect(),
      ['>USER01', '>USER14', '>LINUS'],
    );
    assert.equal(worker.completedTaskCount - startTaskCount, 2);
    assert.equal(worker.broadcastUploadCount, 1);
    prefix.destroy();
  }, 1);
});

test('remote partitionBy places map output on workers and fetches reducer blocks', async () => {
  await withRemoteContext(async (context, workers) => {
    const pairs = context.parallelizePairs([
      ['a', 1], ['b', 2], ['c', 3], ['b', 4], ['a', 5],
    ], 3);
    const defaultPartitions = await pairs.partitionBy(3).glom().collect();
    assert.deepEqual(defaultPartitions.flat().sort(([left], [right]) => left.localeCompare(right)), [
      ['a', 1], ['a', 5], ['b', 2], ['b', 4], ['c', 3],
    ]);
    for (let partitionId = 0; partitionId < defaultPartitions.length; partitionId += 1) {
      for (const [key] of defaultPartitions[partitionId]) {
        assert.equal(defaultPartition(key, 3), partitionId);
      }
    }
    const objectKey = {
      region: 'north',
      labels: new Map([['priority', 3], ['active', true]]),
      observedAt: new Date('2026-12-13T12:00:00.000Z'),
    };
    const objectPartitions = await context.parallelizePairs([[objectKey, 7]], 1)
      .partitionBy(5)
      .glom()
      .collect();
    assert.equal(
      objectPartitions.findIndex((partition) => partition.length > 0),
      defaultPartition(objectKey, 5),
    );
    assert.deepEqual(workers.map((worker) => worker.completedTaskCount).reduce((a, b) => a + b), 12);

    const repartitioned = await context.parallelize([0, 1, 2, 3, 4], 3)
      .repartition(2)
      .repartition(3)
      .glom()
      .collect();
    assert.equal(repartitioned.length, 3);
    assert.deepEqual(
      repartitioned.flat().sort((left, right) => left - right),
      [0, 1, 2, 3, 4],
    );

    const destinations = context.broadcast(new Map([['a', 1], ['b', 2], ['c', 1]]));
    const partitioner = context.task(
      (key, partitionCount) => {
        if (TaskContext.get().attemptNumber < 0) throw new Error('missing task context');
        return destinations.value.get(key) % partitionCount;
      },
      { destinations },
    );
    assert.deepEqual(
      await pairs.partitionBy(3, partitioner).glom().collect(),
      [
        [],
        [['a', 1], ['c', 3], ['a', 5]],
        [['b', 2], ['b', 4]],
      ],
    );
    assert.throws(
      () => pairs.partitionBy(3, (key) => key === 'b' ? 2 : 0),
      /Wrap custom remote partitioners with SparkContext\.task\(\)/,
    );
    destinations.destroy();

    const invalidPartitioner = context.task(() => 3);
    await assert.rejects(
      pairs.partitionBy(3, invalidPartitioner).collect(),
      /Partitioner returned 3/,
    );
  });
});

test('remote reduceByKey combines value-equal keys on worker stages', async () => {
  await withRemoteContext(async (context, workers) => {
    const pairs = context.parallelizePairs([
      [{ region: 'north' }, 1],
      [{ region: 'north' }, 2],
      [{ region: 'north' }, 3],
      [{ region: 'south' }, 4],
    ], 3);
    const add = context.task((left, right) => left + right);
    const tasksBefore = workers.reduce((count, worker) => count + worker.completedTaskCount, 0);
    const result = await pairs.reduceByKey(add, 2).collect();
    const tasksAfter = workers.reduce((count, worker) => count + worker.completedTaskCount, 0);
    assert.deepEqual(
      result.map(([key, value]) => [key.region, value]).sort(([left], [right]) => left.localeCompare(right)),
      [['north', 6], ['south', 4]],
    );
    assert.equal(tasksAfter - tasksBefore, 5);

    const create = context.task((value) => {
      if (TaskContext.get().attemptNumber < 0) throw new Error('missing task context');
      return value;
    });
    const addWithTaskContext = context.task((left, right) => {
      if (TaskContext.get().attemptNumber < 0) throw new Error('missing task context');
      return left + right;
    });
    assert.deepEqual(
      (await pairs.combineByKey(create, addWithTaskContext, addWithTaskContext, 2).collect())
        .map(([key, value]) => [key.region, value])
        .sort(([left], [right]) => left.localeCompare(right)),
      [['north', 6], ['south', 4]],
    );
    assert.deepEqual(
      (await pairs.groupByKey(2).collect())
        .map(([key, values]) => [key.region, values])
        .sort(([left], [right]) => left.localeCompare(right)),
      [['north', [1, 2, 3]], ['south', [4]]],
    );
    const multiplier = context.broadcast(2);
    const sequence = context.task((accumulator, value) => ({
      total: accumulator.total + value * multiplier.value,
    }), { multiplier });
    const combine = context.task((left, right) => ({ total: left.total + right.total }));
    assert.deepEqual(
      (await pairs.aggregateByKey({ total: 0 }, sequence, combine, 2).collect())
        .map(([key, value]) => [key.region, value.total])
        .sort(([left], [right]) => left.localeCompare(right)),
      [['north', 12], ['south', 8]],
    );
    multiplier.destroy();
  });
});

test('remote cogroup and joins shuffle both inputs to reducer workers', async () => {
  await withRemoteContext(async (context, workers) => {
    const left = context.parallelizePairs([
      [{ id: 'north' }, 1],
      [{ id: 'north' }, 3],
      [{ id: 'left-only' }, 5],
    ], 3);
    const right = context.parallelizePairs([
      [{ id: 'north' }, 10],
      [{ id: 'right-only' }, 20],
    ], 2);
    const taskCountBeforeCogroup = workers.reduce(
      (total, worker) => total + worker.completedTaskCount,
      0,
    );

    const grouped = await left.cogroup(right, 2).collect();
    assert.deepEqual(
      grouped.map(([key, [leftValues, rightValues]]) =>
        [key.id, leftValues, rightValues]).sort(([a], [b]) => a.localeCompare(b)),
      [
        ['left-only', [5], []],
        ['north', [1, 3], [10]],
        ['right-only', [], [20]],
      ],
    );
    const taskCountAfterCogroup = workers.reduce(
      (total, worker) => total + worker.completedTaskCount,
      0,
    );
    assert.equal(taskCountAfterCogroup - taskCountBeforeCogroup, 7);

    for (const [method, expected] of [
      ['join', 2n], ['leftOuterJoin', 3n], ['rightOuterJoin', 3n], ['fullOuterJoin', 4n],
    ]) {
      assert.equal(await left[method](right, 2).count(), expected);
    }

    const joined = await left.join(right, 2).collect();
    assert.deepEqual(
      joined.map(([key, [leftValue, rightValue]]) =>
        [key.id, leftValue, rightValue]).sort((a, b) =>
        a[0].localeCompare(b[0]) || a[1] - b[1]),
      [
        ['north', 1, 10],
        ['north', 3, 10],
      ],
    );

    const leftOuter = await left.leftOuterJoin(right, 2).collect();
    assert.deepEqual(
      leftOuter.map(([key, [leftValue, rightValue]]) =>
        [key.id, leftValue, rightValue]).sort((a, b) =>
        a[0].localeCompare(b[0]) || a[1] - b[1]),
      [
        ['left-only', 5, { _tag: 'None' }],
        ['north', 1, { _tag: 'Some', value: 10 }],
        ['north', 3, { _tag: 'Some', value: 10 }],
      ],
    );

    const rightOuter = await left.rightOuterJoin(right, 2).collect();
    assert.deepEqual(
      rightOuter.map(([key, [leftValue, rightValue]]) =>
        [key.id, leftValue, rightValue]).sort((a, b) =>
        a[0].localeCompare(b[0]) || a[2] - b[2]),
      [
        ['north', { _tag: 'Some', value: 1 }, 10],
        ['north', { _tag: 'Some', value: 3 }, 10],
        ['right-only', { _tag: 'None' }, 20],
      ],
    );

    const fullOuter = await left.fullOuterJoin(right, 2).collect();
    assert.deepEqual(
      fullOuter.map(([key, [leftValue, rightValue]]) =>
        [key.id, leftValue, rightValue]).sort((a, b) =>
        a[0].localeCompare(b[0]) || JSON.stringify(a[1]).localeCompare(JSON.stringify(b[1]))),
      [
        ['left-only', { _tag: 'Some', value: 5 }, { _tag: 'None' }],
        ['north', { _tag: 'Some', value: 1 }, { _tag: 'Some', value: 10 }],
        ['north', { _tag: 'Some', value: 3 }, { _tag: 'Some', value: 10 }],
        ['right-only', { _tag: 'None' }, { _tag: 'Some', value: 20 }],
      ],
    );

    assert.deepEqual(
      (await left.subtractByKey(right, 2).collect())
        .map(([key, value]) => [key.id, value]),
      [['left-only', 5]],
    );

    // Stop partway through a group, after crossing the first inner loop.
    const a = context.parallelizePairs([['k', 1], ['k', 2]], 2);
    const b = context.parallelizePairs([['k', 'x'], ['k', 'y']], 2);
    assert.deepEqual(await a.join(b, 1).take(3), [
      ['k', [1, 'x']], ['k', [1, 'y']], ['k', [2, 'x']],
    ]);
    assert.deepEqual(await a.rightOuterJoin(b, 1).take(3), [
      ['k', [{ _tag: 'Some', value: 1 }, 'x']],
      ['k', [{ _tag: 'Some', value: 2 }, 'x']],
      ['k', [{ _tag: 'Some', value: 1 }, 'y']],
    ]);
  });
});

test('remote sortByKey samples key ranges and sorts on reducer workers', async () => {
  await withRemoteContext(async (context, workers) => {
    const input = [
      ['z', 5],
      ['b', 1],
      ['a', 2],
      ['c', 3],
      ['a', 4],
    ];
    const tasksBefore = workers.reduce(
      (total, worker) => total + worker.completedTaskCount,
      0,
    );
    const ascending = context.parallelizePairs(input, 4).sortByKey(true, 3);
    assert.deepEqual(await ascending.collect(), [
      ['a', 2],
      ['a', 4],
      ['b', 1],
      ['c', 3],
      ['z', 5],
    ]);
    const tasksAfter = workers.reduce(
      (total, worker) => total + worker.completedTaskCount,
      0,
    );
    assert.equal(tasksAfter - tasksBefore, 11);

    const descending = context.parallelizePairs(input, 4)
      .sortByKey(false, 3)
      .collect();
    assert.deepEqual(await descending, [
      ['z', 5],
      ['c', 3],
      ['b', 1],
      ['a', 2],
      ['a', 4],
    ]);

    const ranks = context.broadcast(new Map([
      ['a', 4],
      ['b', 1],
      ['c', 3],
      ['z', 2],
    ]));
    const compareByRank = context.task(
      (left, right) => ranks.value.get(left) - ranks.value.get(right),
      { ranks },
    );
    assert.deepEqual(
      await context.parallelizePairs(input, 3)
        .sortByKey(true, 2, compareByRank)
        .collect(),
      [
        ['b', 1],
        ['z', 5],
        ['c', 3],
        ['a', 2],
        ['a', 4],
      ],
    );
    ranks.destroy();
  });
});

test('remote sortBy composes worker key extraction with range sorting', async () => {
  await withRemoteContext(async (context) => {
    const keyOf = context.task((value) => value.rank);
    const values = [
      { rank: 2, id: 'b' },
      { rank: 1, id: 'a1' },
      { rank: 1, id: 'a2' },
      { rank: 3, id: 'c' },
    ];
    assert.deepEqual(
      await context.parallelize(values, 3)
        .sortBy(keyOf, true, 2)
        .collect(),
      [
        { rank: 1, id: 'a1' },
        { rank: 1, id: 'a2' },
        { rank: 2, id: 'b' },
        { rank: 3, id: 'c' },
      ],
    );
    assert.throws(
      () => context.parallelize(values, 2).sortBy((value) => value.rank),
      /Wrap remote task callbacks with SparkContext\.task\(\)/,
    );
  });
});

test('remote subtract and intersection use keyed worker shuffles', async () => {
  await withRemoteContext(async (context, workers) => {
    const left = context.parallelize([
      { id: 'a' },
      { id: 'b' },
      { id: 'b' },
      { id: 'c' },
      { id: 'c' },
    ], 4);
    const right = context.parallelize([
      { id: 'b' },
      { id: 'd' },
    ], 2);
    const tasksBeforeSubtract = workers.reduce(
      (total, worker) => total + worker.completedTaskCount,
      0,
    );
    assert.deepEqual(
      (await left.subtract(right).collect()).map(({ id }) => id).sort(),
      ['a', 'c', 'c'],
    );
    const tasksAfterSubtract = workers.reduce(
      (total, worker) => total + worker.completedTaskCount,
      0,
    );
    assert.equal(tasksAfterSubtract - tasksBeforeSubtract, 10);
    assert.deepEqual(
      (await left.intersection(right).collect()).map(({ id }) => id),
      ['b'],
    );
  });
});

test('remote cartesian executes selected parent partitions on workers', async () => {
  await withRemoteContext(async (context, workers) => {
    const offset = context.broadcast(10);
    const annotateLeft = context.task(async (partitionId, rows) => {
      const output = [];
      for await (const value of rows) {
        output.push([partitionId, value + offset.value]);
      }
      return output;
    }, { offset });
    const tagRight = context.task((value) => value.toUpperCase());
    const left = context.parallelize([1, 2, 3], 2)
      .mapPartitionsWithIndex(annotateLeft);
    const right = context.parallelize(['a', 'b'], 2).map(tagRight);
    const tasksBefore = workers.reduce(
      (total, worker) => total + worker.completedTaskCount,
      0,
    );

    assert.deepEqual(await left.cartesian(right).collect(), [
      [[0, 11], 'A'],
      [[0, 11], 'B'],
      [[1, 12], 'A'],
      [[1, 13], 'A'],
      [[1, 12], 'B'],
      [[1, 13], 'B'],
    ]);
    const tasksAfter = workers.reduce(
      (total, worker) => total + worker.completedTaskCount,
      0,
    );
    assert.equal(tasksAfter - tasksBefore, 4);
    assert.deepEqual(workers.map((worker) => worker.cachedBroadcastCount), [1, 1]);
    offset.destroy();
  });
});

test('remote zip and zipPartitions combine matching partitions on workers', async () => {
  await withRemoteContext(async (context, workers) => {
    const double = context.task((value) => value * 2);
    const uppercase = context.task((value) => value.toUpperCase());
    const left = context.parallelize([1, 2, 3, 4], 2).map(double);
    const right = context.parallelize(['a', 'b', 'c', 'd'], 2).map(uppercase);
    const tasksBeforeZip = workers.reduce(
      (total, worker) => total + worker.completedTaskCount,
      0,
    );

    assert.deepEqual(await left.zip(right).collect(), [
      [2, 'A'],
      [4, 'B'],
      [6, 'C'],
      [8, 'D'],
    ]);
    const tasksAfterZip = workers.reduce(
      (total, worker) => total + worker.completedTaskCount,
      0,
    );
    assert.equal(tasksAfterZip - tasksBeforeZip, 2);

    const summarize = context.task(async (leftRows, rightRows) => {
      const leftValues = [];
      const rightValues = [];
      for await (const value of leftRows) leftValues.push(value);
      for await (const value of rightRows) rightValues.push(value);
      return [[TaskContext.get().partitionId, leftValues, rightValues]];
    });
    assert.deepEqual(
      await context.parallelize([1, 2, 3], 2)
        .zipPartitions(context.parallelize(['a', 'b'], 2), summarize)
        .collect(),
      [
        [0, [1], ['a']],
        [1, [2, 3], ['b']],
      ],
    );
    assert.throws(
      () => context.parallelize([1], 1)
        .zipPartitions(context.parallelize([1], 1), (leftRows) => leftRows),
      /Wrap remote task callbacks with SparkContext\.task\(\)/,
    );
    await assert.rejects(
      context.parallelize([1, 2, 3], 2)
        .zip(context.parallelize(['a', 'b'], 2))
        .collect(),
      /unequal row counts/,
    );
  });
});

test('remote paired operations read just the rows their consumer requests', async () => {
  await withRemoteContext(async context => {
    const reads = context.longAccumulator();
    const closed = context.longAccumulator();
    const input = context.range(0, 1, 1, 1).mapPartitions(context.task(function* () {
      try {
        for (let i = 0; i < 10; i++) {
          reads.add(1n);
          yield i;
        }
      } finally { closed.add(1n); }
    }, { reads, closed }));
    assert.deepEqual(await input.zip(input).take(1), [[0, 0]]);
    assert.equal(reads.value(), 2n);
    assert.equal(closed.value(), 2n);
    const firstLeft = context.task(async left => [(await left.next()).value]);
    assert.deepEqual(await input.zipPartitions(input, firstLeft).collect(), [0]);
    assert.equal(reads.value(), 3n);
    assert.equal(closed.value(), 3n);
    await input.foreachPartition(context.task(async rows => { await rows.next(); }));
    assert.equal(reads.value(), 4n);
    assert.equal(closed.value(), 4n);
    assert.deepEqual(await input.cartesian(input).take(1), [[0, 0]]);
    assert.equal(reads.value(), 6n);
    assert.equal(closed.value(), 6n);
    assert.deepEqual(await input.cartesian(context.parallelize([], 1)).collect(), []);
    assert.ok(reads.value() <= 7n);
  }, 1);
});

test('remote shuffle blocks are removed after successful and failed actions', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-typescript-shuffle-'));
  const workers = await Promise.all([0, 1].map((index) =>
    SparkWorkerServer.start({
      authToken,
      shuffleDirectory: join(directory, `worker-${index}`),
    }),
  ));
  const context = new SparkContext(
    new SparkConf()
      .setMaster('remote')
      .setExecutors(workers.map((worker) => worker.url), authToken),
  );
  const assertNoShuffleBlocks = async () => {
    for (const index of [0, 1]) {
      const entries = await readdir(join(directory, `worker-${index}`), {
        withFileTypes: true,
        recursive: true,
      });
      assert.equal(entries.some((entry) => entry.isFile() && entry.name.endsWith('.block')), false);
    }
  };
  try {
    const values = context.parallelizePairs([['a', 1], ['b', 2], ['c', 3]], 3);
    await values.partitionBy(2).count();
    await assertNoShuffleBlocks();

    const fail = context.task((key) => {
      if (key === 'b') throw new Error('partitioner failed');
      return 0;
    });
    await assert.rejects(values.partitionBy(2, fail).count(), /partitioner failed/);
    await assertNoShuffleBlocks();
  } finally {
    await context.stop();
    await Promise.all(workers.map((worker) => worker.close()));
    await rm(directory, { recursive: true, force: true });
  }
});

test('remote shuffles recover lost map outputs on another worker', async () => {
  await withRemoteContext(async (context, workers) => {
    const originalFetch = globalThis.fetch;
    const mapTasks = [];
    let removal;
    let lostShuffle;
    globalThis.fetch = async (input, options) => {
      const url = new URL(input instanceof Request ? input.url : input);
      if (url.pathname === '/v1/tasks' && options?.method === 'POST') {
        const task = deserialize(Buffer.from(options.body));
        if (task.shuffleOutput !== undefined) {
          mapTasks.push({
            shuffleId: task.shuffleOutput.shuffleId,
            partitionId: task.partitionId,
            attemptNumber: task.attemptNumber,
            endpoint: url.origin,
          });
        }
      }
      const block = /^\/v1\/shuffles\/([^/]+)\/([^/]+)\/\d+\/\d+\/\d+$/u.exec(url.pathname);
      if (block !== null) {
        if (removal === undefined) {
          lostShuffle = block[2];
          removal = Promise.all(workers.map((worker) => originalFetch(
            `${worker.url}/v1/shuffles/${block[1]}/${block[2]}`,
            { method: 'DELETE', headers: { authorization: `Bearer ${authToken}` } },
          ).then((response) => assert.equal(response.status, 204))));
        }
        await removal;
      }
      return originalFetch(input, options);
    };
    try {
      const add = context.task((left, right) => left + right);
      const result = await context.parallelizePairs([
        ['a', 1], ['b', 2], ['a', 3], ['b', 4],
      ], 4).reduceByKey(add, 2).repartition(3).collect();
      assert.deepEqual(result.sort(([left], [right]) => left.localeCompare(right)), [
        ['a', 4], ['b', 6],
      ]);
      assert.ok(removal);
      const recovered = mapTasks.filter((task) =>
        task.shuffleId === lostShuffle && task.attemptNumber > 0);
      assert.ok(recovered.length > 0);
      for (const task of recovered) {
        const original = mapTasks.find((entry) => entry.shuffleId === lostShuffle &&
          entry.partitionId === task.partitionId && entry.attemptNumber === 0);
        assert.ok(original);
        assert.notEqual(task.endpoint, original.endpoint);
      }
    } finally {
      globalThis.fetch = originalFetch;
    }
  });
});

test('remote shuffles recover when a worker goes offline', async () => {
  await withRemoteContext(async (context, workers) => {
    const originalFetch = globalThis.fetch;
    let closing;
    let offlineOrigin;
    globalThis.fetch = async (input, options) => {
      const url = new URL(input instanceof Request ? input.url : input);
      if (/^\/v1\/shuffles\/[^/]+\/[^/]+\/\d+\/\d+\/\d+$/u.test(url.pathname)) {
        if (closing === undefined) {
          const worker = workers.find((entry) => new URL(entry.url).origin === url.origin);
          assert.ok(worker);
          offlineOrigin = url.origin;
          closing = worker.close();
        }
        if (url.origin === offlineOrigin) throw new TypeError('Worker is offline');
      }
      return originalFetch(input, options);
    };
    try {
      const add = context.task((left, right) => left + right);
      const result = await context.parallelizePairs([
        ['a', 1], ['b', 2], ['a', 3], ['b', 4],
      ], 4).reduceByKey(add, 2).collect();
      assert.ok(closing);
      assert.deepEqual(result.sort(([left], [right]) => left.localeCompare(right)), [
        ['a', 4], ['b', 6],
      ]);
    } finally {
      globalThis.fetch = originalFetch;
    }
  });
});

test('recomputed round-robin outputs retain their partition offsets', async () => {
  await withRemoteContext(async (context, workers) => {
    const originalFetch = globalThis.fetch;
    let removal;
    globalThis.fetch = async (input, options) => {
      const url = new URL(input instanceof Request ? input.url : input);
      const block = /^\/v1\/shuffles\/([^/]+)\/([^/]+)\/\d+\/\d+\/\d+$/u.exec(url.pathname);
      if (block !== null) {
        removal ??= Promise.all(workers.map((worker) => originalFetch(
          `${worker.url}/v1/shuffles/${block[1]}/${block[2]}`,
          { method: 'DELETE', headers: { authorization: `Bearer ${authToken}` } },
        ).then((response) => assert.equal(response.status, 204))));
        await removal;
      }
      return originalFetch(input, options);
    };
    try {
      const result = await context.parallelize([5, 1, 4, 2, 3], 2)
        .repartition(3).collectPartitions();
      assert.deepEqual(result, [[5, 2], [1, 3], [4]]);
      assert.ok(removal);
    } finally {
      globalThis.fetch = originalFetch;
    }
  });
});

test('round-robin recovery reports changed partition sizes', async () => {
  await withRemoteContext(async (context, [worker]) => {
    const originalFetch = globalThis.fetch;
    let removal;
    let recomputations = 0;
    globalThis.fetch = async (input, options) => {
      const url = new URL(input instanceof Request ? input.url : input);
      const block = /^\/v1\/shuffles\/([^/]+)\/([^/]+)\/\d+\/\d+\/\d+$/u.exec(url.pathname);
      if (block !== null) {
        removal ??= originalFetch(`${worker.url}/v1/shuffles/${block[1]}/${block[2]}`, {
          method: 'DELETE', headers: { authorization: `Bearer ${authToken}` },
        });
        await removal;
      }
      if (url.pathname === '/v1/tasks' && options?.method === 'POST') {
        const task = deserialize(Buffer.from(options.body));
        if (task.shuffleOutput?.partitionMode === 'roundRobin' && task.attemptNumber > 0) {
          recomputations += 1;
          const response = await originalFetch(input, options);
          const payload = deserialize(Buffer.from(await response.arrayBuffer()));
          payload.result[0] += 1;
          return new Response(serialize(payload), {
            status: response.status,
            headers: { 'content-type': 'application/vnd.spark-typescript.task' },
          });
        }
      }
      return originalFetch(input, options);
    };
    try {
      await assert.rejects(
        context.parallelize([1, 2, 3], 1).repartition(2).collect(),
        /changed its row count/,
      );
      assert.equal(recomputations, 1);
    } finally {
      globalThis.fetch = originalFetch;
    }
  }, 1);
});

test('an isolated missing block only recomputes its own map', async () => {
  await withRemoteContext(async (context) => {
    const originalFetch = globalThis.fetch;
    const repaired = [];
    let failed = false;
    globalThis.fetch = async (input, options) => {
      const url = new URL(input instanceof Request ? input.url : input);
      const block = /^\/v1\/shuffles\/[^/]+\/[^/]+\/(\d+)\/(\d+)\/\d+$/u.exec(url.pathname);
      if (block && block[1] === '0' && block[2] === '0') {
        failed = true;
        return new Response(null, { status: 404 });
      }
      if (url.pathname === '/v1/tasks' && options?.method === 'POST') {
        const task = deserialize(Buffer.from(options.body));
        if (task.shuffleOutput && task.attemptNumber > 0) repaired.push(task.partitionId);
      }
      return originalFetch(input, options);
    };
    try {
      const pairs = [['a', 1], ['b', 2], ['c', 3], ['d', 4]];
      const result = await context.parallelizePairs(pairs, 4).partitionBy(2).collect();
      assert.deepEqual(result.sort(), pairs.sort());
      assert.equal(failed, true);
      assert.deepEqual([...new Set(repaired)], [0]);
    } finally {
      globalThis.fetch = originalFetch;
    }
  }, 1);
});

test('remote shuffle recovery stops after the configured failure limit', async () => {
  await withRemoteContext(async (context) => {
    const originalFetch = globalThis.fetch;
    const attempts = [];
    globalThis.fetch = async (input, options) => {
      const url = new URL(input instanceof Request ? input.url : input);
      const block = /^\/v1\/shuffles\/[^/]+\/[^/]+\/\d+\/(\d+)\/\d+$/u.exec(url.pathname);
      if (block !== null) {
        attempts.push(Number(block[1]));
        return new Response(null, { status: 404 });
      }
      return originalFetch(input, options);
    };
    try {
      await assert.rejects(
        context.parallelizePairs([['a', 1]], 1).partitionBy(1).collect(),
        /returned HTTP 404/,
      );
      assert.deepEqual([...new Set(attempts)], [0, 1, 2, 3, 4]);
    } finally {
      globalThis.fetch = originalFetch;
    }
  }, 1);
});

test('remote argument errors retain their code and skip task retries', async () => {
  await withRemoteContext(async (context) => {
    const originalFetch = globalThis.fetch;
    let submissions = 0;
    globalThis.fetch = async (input, options) => {
      const url = new URL(input instanceof Request ? input.url : input);
      if (url.pathname === '/v1/tasks' && options?.method === 'POST') submissions += 1;
      return originalFetch(input, options);
    };
    try {
      const invalidPartitioner = context.task(() => -1);
      await assert.rejects(
        context.parallelizePairs([['a', 1]], 1).partitionBy(1, invalidPartitioner).collect(),
        (error) => error.code === 'INVALID_ARGUMENT',
      );
      assert.equal(submissions, 1);
    } finally {
      globalThis.fetch = originalFetch;
    }
  }, 1);
});

test('remote cleanup finishes when a worker stops responding', async () => {
  await withRemoteContext(async (context) => {
    const originalFetch = globalThis.fetch;
    const originalTimeout = AbortSignal.timeout;
    const timedOut = [];
    AbortSignal.timeout = () => originalTimeout(30);
    globalThis.fetch = async (input, options) => {
      if (options?.method === 'DELETE') {
        assert.ok(options.signal);
        return new Promise((_, reject) => {
          options.signal.addEventListener('abort', () => {
            timedOut.push(new URL(input).pathname);
            reject(options.signal.reason);
          }, { once: true });
        });
      }
      return originalFetch(input, options);
    };
    try {
      const value = context.broadcast(2);
      const multiply = context.task((number) => number * value.value, { value });
      await context.parallelize([1], 1).map(multiply).repartition(1).count();
      for (let index = 0; index < 100; index += 1) value.unpersist();
      await context.stop();
      assert.ok(timedOut.some((path) => path.startsWith('/v1/shuffles/')));
      assert.ok(timedOut.some((path) => /^\/v1\/broadcasts\/[^/]+\/\d+$/u.test(path)));
      assert.ok(timedOut.some((path) => /^\/v1\/broadcasts\/[^/]+$/u.test(path)));
      assert.equal(timedOut.filter((path) => /^\/v1\/broadcasts\/[^/]+\/\d+$/u.test(path)).length, 1);
    } finally {
      globalThis.fetch = originalFetch;
      AbortSignal.timeout = originalTimeout;
    }
  }, 1);
});

test('context stop waits for shuffle cleanup from actions and paused iterators', async () => {
  for (const mode of ['action', 'iterator']) {
    await withRemoteContext(async (context) => {
      const entered = Promise.withResolvers();
      const release = Promise.withResolvers();
      const originalFetch = globalThis.fetch;
      globalThis.fetch = async (input, options) => {
        if (options?.method === 'DELETE' && new URL(input).pathname.startsWith('/v1/shuffles/')) {
          entered.resolve();
          await release.promise;
        }
        return originalFetch(input, options);
      };
      let iterator;
      let action;
      try {
        const shuffled = context.parallelizePairs([['a', 1]], 1).partitionBy(1);
        if (mode === 'action') {
          action = shuffled.collect();
          void action.catch(() => undefined);
        } else {
          iterator = shuffled.toLocalIterator()[Symbol.asyncIterator]();
          assert.deepEqual((await iterator.next()).value, ['a', 1]);
          void context.stop();
        }
        await entered.promise;
        let stopped = false;
        const stopping = context.stop().then(() => { stopped = true; });
        await new Promise((resolve) => setImmediate(resolve));
        assert.equal(stopped, false);
        release.resolve();
        await stopping;
        if (action !== undefined) await Promise.allSettled([action]);
        await iterator?.return?.();
      } finally {
        release.resolve();
        globalThis.fetch = originalFetch;
      }
    }, 1);
  }
});

test('remote foreach actions run callbacks on workers', async () => {
  const received = [];
  const receiver = createServer((request, response) => {
    let body = '';
    request.setEncoding('utf8');
    request.on('data', (chunk) => { body += chunk; });
    request.on('end', () => {
      received.push([request.url, Number(body)]);
      response.writeHead(204);
      response.end();
    });
  });
  await new Promise((resolve, reject) => {
    receiver.once('error', reject);
    receiver.listen(0, '127.0.0.1', resolve);
  });
  const address = receiver.address();
  const receiverUrl = `http://127.0.0.1:${address.port}`;
  try {
    await withRemoteContext(async (context) => {
      const postValue = context.task(async (value) => {
        await fetch(`${receiverUrl}/value`, {
          method: 'POST',
          body: String(value),
        });
      }, { receiverUrl });
      await context.parallelize([5, 6, 7], 3).foreach(postValue);

      const postPartitionTotal = context.task(async (values) => {
        let total = 0;
        for await (const value of values) total += value;
        await fetch(`${receiverUrl}/partition`, {
          method: 'POST',
          body: String(total),
        });
      }, { receiverUrl });
      await context.parallelize([1, 2, 3, 4], 2)
        .foreachPartition(postPartitionTotal);
      await assert.rejects(
        context.parallelize([1], 1).foreach(() => undefined),
        /Wrap remote task callbacks with SparkContext\.task\(\)/,
      );
    }, 1);
  } finally {
    await new Promise((resolve, reject) => {
      receiver.close((error) => error === undefined ? resolve() : reject(error));
    });
  }

  assert.deepEqual(
    received.filter(([path]) => path === '/value').map(([, value]) => value).sort(),
    [5, 6, 7],
  );
  assert.deepEqual(
    received.filter(([path]) => path === '/partition').map(([, value]) => value).sort(),
    [3, 7],
  );
});

test('remote workers require authentication and expose health status', async () => {
  const worker = await SparkWorkerServer.start({ authToken });
  try {
    const health = await fetch(`${worker.url}/health`);
    assert.equal(health.status, 200);
    assert.deepEqual(await health.json(), { status: 'ok' });

    const rejected = await fetch(`${worker.url}/v1/tasks`, {
      method: 'POST',
      headers: { authorization: 'Bearer incorrect-token' },
      body: 'not a task',
    });
    assert.equal(rejected.status, 401);

    const broadcastUploadRejected = await fetch(`${worker.url}/v1/broadcasts`, {
      method: 'PUT',
      headers: { authorization: 'Bearer incorrect-token' },
      body: 'not a broadcast',
    });
    assert.equal(broadcastUploadRejected.status, 401);

    const broadcastDeleteRejected = await fetch(`${worker.url}/v1/broadcasts/context/0`, {
      method: 'DELETE',
      headers: { authorization: 'Bearer incorrect-token' },
    });
    assert.equal(broadcastDeleteRejected.status, 401);

    const shuffleUploadRejected = await fetch(`${worker.url}/v1/shuffles`, {
      method: 'PUT',
      headers: { authorization: 'Bearer incorrect-token' },
      body: 'not a shuffle block',
    });
    assert.equal(shuffleUploadRejected.status, 401);

    const shuffleReadRejected = await fetch(
      `${worker.url}/v1/shuffles/context/shuffle/0/0/0`,
      { headers: { authorization: 'Bearer incorrect-token' } },
    );
    assert.equal(shuffleReadRejected.status, 401);
    assert.equal(worker.completedTaskCount, 0);
    assert.equal(worker.cachedBroadcastCount, 0);
  } finally {
    await worker.close();
  }
});

test('remote task cancellation reaches TaskContext', async () => {
  await withRemoteContext(async (context) => {
    const pendingTask = context.task(async (value) => {
      await new Promise((resolve, reject) => {
        const signal = TaskContext.get().signal;
        let timeout;
        const cancel = () => {
          clearTimeout(timeout);
          reject(new Error('remote task cancelled'));
        };
        if (signal.aborted) {
          cancel();
          return;
        }
        signal.addEventListener('abort', cancel, { once: true });
        timeout = setTimeout(resolve, 5000);
      });
      return value;
    });
    const controller = new AbortController();
    const pending = context.parallelize([1], 1)
      .map(pendingTask)
      .collect({ signal: controller.signal });
    setTimeout(() => controller.abort(new Error('cancel job')), 30);
    await assert.rejects(pending, /cancel/i);
  }, 1);
});

test('remote task failures carry attempt numbers through retry handling', async () => {
  await withRemoteContext(async (context, workers) => {
    const total = context.longAccumulator('remote-retry');
    const retryOnce = context.task((value) => {
      total.add(1n);
      if (TaskContext.get().attemptNumber === 0) throw new Error('retry this task');
      return value;
    }, { total });
    assert.deepEqual(
      await context.parallelize([7], 1).map(retryOnce).collect(),
      [7],
    );
    assert.equal(workers[0].completedTaskCount, 1);
    assert.equal(total.sum(), 1n);
    assert.equal(total.count(), 1n);
  }, 1);
});

test('remote workers commit long and double accumulator updates', async () => {
  await withRemoteContext(async (context) => {
    const longTotal = context.longAccumulator('remote-long');
    const addLong = context.task((value) => {
      longTotal.add(value);
      return value;
    }, { longTotal });
    assert.deepEqual(
      await context.parallelize([1, 2, 3], 3).map(addLong).collect(),
      [1, 2, 3],
    );
    assert.equal(longTotal.sum(), 6n);
    assert.equal(longTotal.count(), 3n);

    const doubleTotal = context.doubleAccumulator('remote-double');
    const addDouble = context.task((value) => {
      doubleTotal.add(value / 2);
      return value;
    }, { doubleTotal });
    assert.deepEqual(
      await context.parallelize([2, 4, 6], 3).map(addDouble).collect(),
      [2, 4, 6],
    );
    assert.equal(doubleTotal.sum(), 6);
    assert.equal(doubleTotal.count(), 3n);
  });
});

test('stopping a remote context clears worker broadcast caches', async () => {
  const worker = await SparkWorkerServer.start({ authToken });
  const firstContext = new SparkContext(
    new SparkConf()
      .setMaster('remote')
      .setExecutors([worker.url], authToken),
  );
  const secondContext = new SparkContext(
    new SparkConf()
      .setMaster('remote')
      .setExecutors([worker.url], authToken),
  );
  try {
    const firstLookup = firstContext.broadcast(new Map([['key', 'first']]));
    const firstRead = firstContext.task(
      (key) => lookup.value.get(key),
      { lookup: firstLookup },
    );
    const secondLookup = secondContext.broadcast(new Map([['key', 'second']]));
    const secondRead = secondContext.task(
      (key) => lookup.value.get(key),
      { lookup: secondLookup },
    );
    assert.deepEqual(
      await firstContext.parallelize(['key'], 1).map(firstRead).collect(),
      ['first'],
    );
    assert.deepEqual(
      await secondContext.parallelize(['key'], 1).map(secondRead).collect(),
      ['second'],
    );
    assert.equal(worker.cachedBroadcastCount, 2);
    await firstContext.stop();
    assert.equal(worker.cachedBroadcastCount, 1);
    assert.deepEqual(
      await secondContext.parallelize(['key'], 1).map(secondRead).collect(),
      ['second'],
    );
    await secondContext.stop();
    assert.equal(worker.cachedBroadcastCount, 0);
  } finally {
    await Promise.all([firstContext.stop(), secondContext.stop()]);
    await worker.close();
  }
});

test('unpersist releases worker broadcasts after active tasks and reloads them', async () => {
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  let requests = 0;
  const gate = createServer((_request, response) => {
    requests += 1;
    if (requests === 1) {
      entered.resolve();
      void release.promise.then(() => response.end());
    } else {
      response.end();
    }
  });
  await new Promise((resolve) => gate.listen(0, '127.0.0.1', resolve));
  const gateUrl = `http://127.0.0.1:${gate.address().port}`;
  try {
    await withRemoteContext(async (context, [worker]) => {
      const lookup = context.broadcast(new Map([['key', 'value']]));
      const read = context.task(async (key) => {
        await (await fetch(gateUrl)).text();
        return lookup.value.get(key);
      }, { lookup, gateUrl });
      const values = context.parallelize(['key'], 1).map(read);
      const active = values.collect();
      try {
        await Promise.race([
          entered.promise,
          active.then(() => { throw new Error('Task finished before reaching the gate'); }),
        ]);
        assert.equal(worker.activeTaskCount, 1);
        assert.equal(lookup.unpersist(), lookup);
        const reloaded = values.collect();
        release.resolve();
        assert.deepEqual(await active, ['value']);
        assert.deepEqual(await reloaded, ['value']);
        assert.equal(worker.broadcastUploadCount, 2);
        assert.equal(worker.cachedBroadcastCount, 1);

        lookup.unpersist();
        for (let attempt = 0; attempt < 200 && worker.cachedBroadcastCount !== 0; attempt += 1) {
          await new Promise((resolve) => setTimeout(resolve, 2));
        }
        assert.equal(worker.cachedBroadcastCount, 0);
        assert.equal(lookup.value.get('key'), 'value');
        assert.deepEqual(await values.collect(), ['value']);
        assert.equal(worker.broadcastUploadCount, 3);
      } finally {
        release.resolve();
      }
    }, 1);
  } finally {
    release.resolve();
    gate.closeAllConnections();
    await new Promise((resolve) => gate.close(resolve));
  }
});

test('concurrent context stops wait for worker cleanup', async () => {
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  const worker = createServer((_request, response) => {
    entered.resolve();
    void release.promise.then(() => response.writeHead(204).end());
  });
  await new Promise((resolve) => worker.listen(0, '127.0.0.1', resolve));
  const context = new SparkContext(new SparkConf()
    .setMaster('remote')
    .setExecutors([`http://127.0.0.1:${worker.address().port}`], authToken));
  try {
    const first = context.stop();
    await entered.promise;
    let finished = false;
    const second = context.stop().then(() => { finished = true; });
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(finished, false);
    release.resolve();
    await Promise.all([first, second]);
    assert.equal(finished, true);
  } finally {
    release.resolve();
    await context.stop();
    worker.closeAllConnections();
    await new Promise((resolve) => worker.close(resolve));
  }
});

test('concurrent worker closes wait for shuffle cleanup', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-worker-close-'));
  const worker = await SparkWorkerServer.start({ authToken, shuffleDirectory: directory });
  try {
    const first = worker.close();
    await worker.close();
    assert.deepEqual(await readdir(directory), []);
    await first;
  } finally {
    await worker.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test('worker lifecycle and request limits are validated', async () => {
  const worker = await SparkWorkerServer.start({
    authToken,
    maxRequestBytes: 1,
    advertisedHost: 'executor.example',
  });
  assert.match(worker.url, /^http:\/\/executor\.example:/u);
  try {
    const oversized = await fetch(`${worker.url.replace('executor.example', '127.0.0.1')}/v1/tasks`, {
      method: 'POST',
      headers: { authorization: `Bearer ${authToken}` },
      body: 'too large',
    });
    assert.equal(oversized.status, 413);

    const oversizedBroadcast = await fetch(
      `${worker.url.replace('executor.example', '127.0.0.1')}/v1/broadcasts`,
      {
        method: 'PUT',
        headers: { authorization: `Bearer ${authToken}` },
        body: 'too large',
      },
    );
    assert.equal(oversizedBroadcast.status, 413);

    const oversizedShuffle = await fetch(
      `${worker.url.replace('executor.example', '127.0.0.1')}/v1/shuffles`,
      {
        method: 'PUT',
        headers: { authorization: `Bearer ${authToken}` },
        body: 'too large',
      },
    );
    assert.equal(oversizedShuffle.status, 413);
  } finally {
    await worker.close();
    await worker.close();
  }

  await assert.rejects(
    SparkWorkerServer.start({ authToken, host: 42 }),
    { code: 'INVALID_ARGUMENT' },
  );

  const occupied = await SparkWorkerServer.start({ authToken });
  try {
    await assert.rejects(
      SparkWorkerServer.start({
        authToken,
        host: '127.0.0.1',
        port: Number(new URL(occupied.url).port),
      }),
      { code: 'EADDRINUSE' },
    );
  } finally {
    await occupied.close();
  }
});

test('workers store, fetch, and remove disk-backed shuffle blocks', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-shuffle-test-'));
  const worker = await SparkWorkerServer.start({ authToken, shuffleDirectory: directory });
  const address = {
    contextId: 'context-1',
    shuffleId: 'shuffle-1',
    mapPartitionId: 2,
    attemptNumber: 1,
    reducePartitionId: 3,
  };
  const records = [['north', 5n], ['south', 7n]];
  try {
    const uploaded = await fetch(`${worker.url}/v1/shuffles`, {
      method: 'PUT',
      headers: {
        authorization: `Bearer ${authToken}`,
        'content-type': 'application/vnd.spark-typescript.shuffle-block',
      },
      body: serialize({ address, records }),
    });
    assert.equal(uploaded.status, 204);

    const blockUrl = `${worker.url}/v1/shuffles/context-1/shuffle-1/2/1/3`;
    const fetched = await fetch(blockUrl, {
      headers: { authorization: `Bearer ${authToken}` },
    });
    assert.equal(fetched.status, 200);
    assert.deepEqual(
      deserialize(Buffer.from(await fetched.arrayBuffer())),
      { address, records },
    );

    const missing = await fetch(`${worker.url}/v1/shuffles/context-1/shuffle-1/2/0/3`, {
      headers: { authorization: `Bearer ${authToken}` },
    });
    assert.equal(missing.status, 404);

    const removed = await fetch(`${worker.url}/v1/shuffles/context-1/shuffle-1`, {
      method: 'DELETE',
      headers: { authorization: `Bearer ${authToken}` },
    });
    assert.equal(removed.status, 204);
    assert.equal((await fetch(blockUrl, {
      headers: { authorization: `Bearer ${authToken}` },
    })).status, 404);
  } finally {
    await worker.close();
    assert.deepEqual(await readdir(directory), []);
    await rm(directory, { recursive: true, force: true });
  }
});

test('closing a worker cancels active remote tasks and can be repeated', async () => {
  const worker = await SparkWorkerServer.start({ authToken });
  const context = new SparkContext(
    new SparkConf()
      .setMaster('remote')
      .setExecutors([worker.url], authToken)
      .set('spark.task.maxFailures', '1'),
  );
  try {
    const waitForCancellation = context.task(async (value) => {
      await new Promise((resolve, reject) => {
        const signal = TaskContext.get().signal;
        let timeout;
        const cancel = () => {
          clearTimeout(timeout);
          reject(new Error('worker is closing'));
        };
        signal.addEventListener('abort', cancel, { once: true });
        timeout = setTimeout(resolve, 5000);
      });
      return value;
    });
    const pending = context.parallelize([1], 1)
      .map(waitForCancellation)
      .collect();
    const rejected = assert.rejects(pending);
    for (let attempt = 0; attempt < 100 && worker.activeTaskCount === 0; attempt += 1) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    assert.equal(worker.activeTaskCount, 1);
    await worker.close();
    await rejected;
  } finally {
    await context.stop();
    await worker.close();
  }
});

test('range DataFrames use remote partitions and count directly from bounds', async () => {
  await withRemoteContext(async (context, workers) => {
    const spark = new SparkSession(context);
    const frame = spark.range(11n, -1n, -2n, 4);
    assert.equal(await frame.count(), 6n);
    assert.ok(workers.every(worker => worker.completedTaskCount === 0));
    assert.deepEqual(await frame.collect(), [[11n], [9n], [7n], [5n], [3n], [1n]]);
    assert.ok(workers.every(worker => worker.completedTaskCount > 0));
    const min = -(1n << 63n);
    const wide = context.range(min, 1n, 1n, 1);
    assert.deepEqual(await wide.take(3), [min, min + 1n, min + 2n]);
  });
});
