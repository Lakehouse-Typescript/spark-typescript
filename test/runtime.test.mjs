import assert from 'node:assert/strict';
import { mkdtemp, mkdir, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { deserialize, serialize } from 'node:v8';
import { basename, join } from 'node:path';
import { tmpdir } from 'node:os';
import test from 'node:test';

import {
  Broadcast,
  PairRDD,
  RDD,
  SparkConf,
  SparkContext,
  SparkError,
  TaskContext,
  defaultPartition,
} from '../dist/index.js';

test('RDD and task contexts are created through Spark factories', () => {
  assert.throws(() => new RDD(), { code: 'INVALID_ARGUMENT' });
  assert.throws(() => new PairRDD(), { code: 'INVALID_ARGUMENT' });
  assert.throws(() => new TaskContext(), { code: 'TASK_FAILED' });
});

test('runtime factories reject calls without the internal capability', async () => {
  await withContext((context) => {
    const invalidToken = Symbol('invalid factory token');
    const computeEmptyPartition = async function* () {};

    assert.throws(() => RDD._create(invalidToken, {}), {
      code: 'INVALID_ARGUMENT',
    });
    assert.throws(() => PairRDD._createPair(invalidToken, {}), {
      code: 'INVALID_ARGUMENT',
    });
    assert.throws(() => TaskContext._create(invalidToken, {}), {
      code: 'TASK_FAILED',
    });
    assert.throws(() => Broadcast._create(invalidToken, 0, 'value', () => {}), {
      code: 'INVALID_ARGUMENT',
    });
    assert.throws(() => context._createRDD(
      invalidToken,
      'ForgedRDD',
      1,
      [],
      computeEmptyPartition,
    ), { code: 'INVALID_ARGUMENT' });
    assert.throws(() => context._mapToPair(
      invalidToken,
      context.emptyRDD(),
      (value) => [value, value],
    ), { code: 'INVALID_ARGUMENT' });
    assert.throws(() => context._createPairRDD(invalidToken, {
      name: 'ForgedPairRDD',
      numPartitions: 0,
      dependencies: [],
      computePartition: computeEmptyPartition,
    }), { code: 'INVALID_ARGUMENT' });
  });
});

async function withContext(run, master = 'local[2]') {
  const context = new SparkContext(new SparkConf().setMaster(master));
  try {
    return await run(context);
  } finally {
    await context.stop();
  }
}

test('parallelize creates balanced partitions and transformations stay lazy', async () => {
  await withContext(async (context) => {
    let maps = 0;
    const rdd = context.parallelize([0, 1, 2, 3, 4, 5], 3)
      .map((value) => {
        maps += 1;
        return value * 2;
      });

    assert.equal(maps, 0);
    assert.deepEqual(await rdd.glom().collect(), [[0, 2], [4, 6], [8, 10]]);
    assert.equal(maps, 6);
  });
});

test('collectPartitions preserves each partition boundary', async () => {
  await withContext(async (context) => {
    const values = context.parallelize([1, 2, 3], 5);
    assert.deepEqual(await values.collectPartitions(), [[], [1], [], [2], [3]]);
  });
});

test('parallelizePairs creates keyed partitions directly', async () => {
  await withContext(async (context) => {
    const pairs = context.parallelizePairs([
      ['a', 1],
      ['b', 2],
      ['a', 3],
    ], 2);

    assert.deepEqual(await pairs.glom().collect(), [
      [['a', 1]],
      [['b', 2], ['a', 3]],
    ]);
  });
});

test('range creates balanced lazy number and bigint partitions', async () => {
  await withContext(async (context) => {
    assert.deepEqual(await context.range(0, 8, 1, 3).glom().collect(), [
      [0, 1], [2, 3, 4], [5, 6, 7],
    ]);
    assert.deepEqual(
      await context.range(10n, 0n, -3n, 2).collect(),
      [10n, 7n, 4n, 1n],
    );
    assert.deepEqual(await context.range(4, 4).collect(), []);
    assert.deepEqual(
      await context.range(0n, 10n ** 30n, 10n ** 20n, 4).take(3),
      [0n, 10n ** 20n, 2n * 10n ** 20n],
    );
    assert.throws(() => context.range(0, 4, 0), /step must not be zero/);
    assert.throws(() => context.range(0, 4n), /one numeric type/);
    assert.throws(() => context.range(Number.MAX_SAFE_INTEGER + 1, 4), /safe integers/);
  });
});

test('foreach and foreachPartition execute terminal actions per task', async () => {
  await withContext(async (context) => {
    const values = context.parallelize([1, 2, 3, 4, 5], 3);
    const visited = [];
    await values.foreach(async (value) => {
      await Promise.resolve();
      visited.push(value);
    });
    assert.deepEqual(visited.sort((left, right) => left - right), [1, 2, 3, 4, 5]);

    const partitions = [];
    await values.foreachPartition(async (rows) => {
      const partitionId = TaskContext.get().partitionId;
      const partitionValues = [];
      for await (const value of rows) partitionValues.push(value);
      partitions.push([partitionId, partitionValues]);
    });
    assert.deepEqual(partitions.sort(([left], [right]) => left - right), [
      [0, [1]],
      [1, [2, 3]],
      [2, [4, 5]],
    ]);
  });
});

test('map, filter, flatMap, and asynchronous callbacks compose', async () => {
  await withContext(async (context) => {
    const values = await context.parallelize([1, 2, 3, 4], 4)
      .filter(async (value) => value % 2 === 0)
      .flatMap((value) => [value, value * 10])
      .map(async (value) => value + 1)
      .collect();

    assert.deepEqual(values, [3, 21, 5, 41]);
  });
});

test('keyBy adds lazy keys while keeping source values and partition count', async () => {
  await withContext(async (context) => {
    let keys = 0;
    const keyed = context.parallelize(['alpha', 'beta', 'apricot'], 2)
      .keyBy(async (value) => {
        keys += 1;
        return value[0];
      });

    assert.equal(keys, 0);
    assert.equal(keyed.numPartitions, 2);
    assert.deepEqual(await keyed.collect(), [
      ['a', 'alpha'], ['b', 'beta'], ['a', 'apricot'],
    ]);
    assert.equal(keys, 3);
  });
});

test('local task concurrency respects local master parallelism', async () => {
  await withContext(async (context) => {
    let active = 0;
    let peak = 0;
    const values = await context.parallelize([0, 1, 2, 3], 4)
      .map(async (value) => {
        active += 1;
        peak = Math.max(peak, active);
        await new Promise((resolve) => setTimeout(resolve, 5));
        active -= 1;
        return value;
      })
      .collect();

    assert.deepEqual(values, [0, 1, 2, 3]);
    assert.equal(peak, 2);
  }, 'local[2]');
});

test('local master syntax sets parallelism and task failure limit', async () => {
  const context = new SparkContext(new SparkConf().setMaster('local[1, 2]'));
  try {
    let attempts = 0;
    const values = await context.parallelize([1], 1)
      .map(() => {
        attempts += 1;
        if (attempts === 1) throw new Error('retry once');
        return 1;
      })
      .collect();
    assert.deepEqual(values, [1]);
    assert.equal(attempts, 2);
  } finally {
    await context.stop();
  }

  assert.throws(
    () => new SparkContext(new SparkConf().setMaster('local[1, 0]')),
    /Task failure limit/,
  );
});

test('keyed aggregation and joins preserve all matching values', async () => {
  await withContext(async (context) => {
    const counts = await context.parallelize(['a', 'b', 'a', 'c', 'b', 'a'], 4)
      .mapToPair((key) => [key, 1] )
      .reduceByKey((left, right) => left + right, 3)
      .collectAsMap();
    assert.deepEqual([...counts.entries()].sort(), [['a', 3], ['b', 2], ['c', 1]]);

    const left = context.parallelize([['k', 1], ['k', 2], ['x', 9]], 2)
      .mapToPair((pair) => pair);
    const right = context.parallelize([['k', 'a'], ['k', 'b']], 2)
      .mapToPair((pair) => pair);
    const joined = left.join(right);
    assert.equal(joined.partitioner.numPartitions, 2);
    assert.deepEqual(await joined.collect(), [
      ['k', [1, 'a']], ['k', [1, 'b']], ['k', [2, 'a']], ['k', [2, 'b']],
    ]);
  });
});

test('take(1) stops join expansion after the first pair of a key', async (t) => {
  await withContext(async (context) => {
    const left = context.parallelizePairs([['k', 1], ['k', 2]], 1);
    const right = context.parallelizePairs([['k', 'a'], ['k', 'b']], 1);
    // Both inputs must be shuffled. Only guard reads of the finished groups.
    const groups = left.cogroup(right).mapValues(([a, b]) => {
      for (const values of [a, b]) {
        Object.defineProperty(values, 1, {
          get() { assert.fail('read beyond the first match'); },
        });
      }
      return [a, b];
    });
    t.mock.method(left, 'cogroup', () => groups);
    const first = { _tag: 'Some', value: 1 };
    const second = { _tag: 'Some', value: 'a' };
    assert.deepEqual(await left.join(right).take(1), [['k', [1, 'a']]]);
    assert.deepEqual(await left.leftOuterJoin(right).take(1), [['k', [1, second]]]);
    assert.deepEqual(await left.rightOuterJoin(right).take(1), [['k', [first, 'a']]]);
    assert.deepEqual(await left.fullOuterJoin(right).take(1), [['k', [first, second]]]);
  });
});

test('join counts use exact group sizes without iterating matches', async t => {
  await withContext(async context => {
    const left = context.parallelizePairs([['k', 1], ['l', 2], ['l', 3]], 2);
    const right = context.parallelizePairs([['k', 'a'], ['r', 'b']], 2);
    const groups = left.cogroup(right).mapValues(([a, b]) => {
      if (a.length && b.length) {
        // Sparse arrays let us verify products above the safe integer limit.
        a.length = 100_000_001;
        b.length = 100_000_003;
      }
      for (const values of [a, b]) {
        values[Symbol.iterator] = () => assert.fail('expanded a join during count');
      }
      return [a, b];
    });
    t.mock.method(left, 'cogroup', () => groups);
    const matches = 100_000_001n * 100_000_003n;
    const joined = left.join(right);
    assert.equal(await joined.count(), matches);
    assert.throws(() => joined.checkpoint(), /before an RDD is evaluated/);
    assert.equal(await left.leftOuterJoin(right).count(), matches + 2n);
    assert.equal(await left.rightOuterJoin(right).count(), matches + 1n);
    assert.equal(await left.fullOuterJoin(right).count(), matches + 3n);
    const fresh = left.join(right);
    const aborted = { signal: AbortSignal.abort() };
    await assert.rejects(fresh.count(aborted), { name: 'AbortError' });
    await assert.rejects(fresh.countApprox(5000, 0.95, aborted), { name: 'AbortError' });
    await assert.rejects(fresh.countApprox(-1), /timeout/);
    fresh.checkpoint();
  });
});

test('count materializes persisted joins and still evaluates transformations', async t => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-join-count-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  await withContext(async context => {
    context.setCheckpointDir(directory);
    let reads = 0;
    const left = context.parallelizePairs([[1, 2], [1, 3]], 1).mapValues(value => {
      reads++;
      return value;
    });
    const right = context.parallelizePairs([[1, 4]], 1);
    for (const storage of ['cache', 'checkpoint']) {
      const joined = left.join(right);
      if (storage === 'cache') { joined.cache(); }
      else { joined.checkpoint(); }
      assert.equal(await joined.count(), 2n);
      if (storage === 'checkpoint') { assert(joined.isCheckpointed()); }
      const afterCount = reads;
      assert.deepEqual(await joined.collect(), [[1, [2, 4]], [1, [3, 4]]]);
      assert.equal(reads, afterCount);
    }
    const joined = left.join(right);
    assert.equal(await joined.filter(([, [v]]) => v === 2).count(), 1n);
    await assert.rejects(joined.map(() => { throw new Error('bad match'); }).count(), /bad match/);
    const estimate = await joined.countApprox(5000);
    assert.equal((await estimate.getFinalValue()).mean, 2);
  });
});

test('cartesian counts materialize persisted output and evaluate downstream callbacks', async t => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-cartesian-count-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  await withContext(async context => {
    context.setCheckpointDir(directory);
    let reads = 0;
    const left = context.range(0, 3, 1, 2).map(i => { reads++; return i; });
    const right = context.parallelize(['a', 'b'], 1);
    for (const storage of ['cache', 'checkpoint']) {
      const pairs = left.cartesian(right);
      if (storage === 'cache') { pairs.cache(); }
      else { pairs.checkpoint(); }
      assert.equal(await pairs.count(), 6n);
      if (storage === 'checkpoint') { assert(pairs.isCheckpointed()); }
      const afterCount = reads;
      assert.deepEqual(await pairs.collect(), [[0, 'a'], [0, 'b'], [1, 'a'], [1, 'b'], [2, 'a'], [2, 'b']]);
      assert.equal(reads, afterCount);
    }
    const pairs = left.cartesian(right);
    assert.equal(await pairs.filter(([a]) => a > 0).count(), 4n);
    await assert.rejects(pairs.map(() => { throw new Error('bad pair'); }).count(), /bad pair/);
    left.cache();
    assert.equal(await pairs.count(), 6n);
    const afterCount = reads;
    assert.deepEqual(await left.collect(), [0, 1, 2]);
    assert.equal(reads, afterCount);
  });
});

test('keyed aggregate, outer joins, cogroup, sorting, and lookup compose', async () => {
  await withContext(async (context) => {
    const left = context.parallelize([['a', 1], ['a', 2], ['b', 3]], 3)
      .mapToPair((pair) => pair);
    const right = context.parallelize([['a', 'x'], ['c', 'y']], 2)
      .mapToPair((pair) => pair);

    assert.deepEqual(
      await left.aggregateByKey(0, (total, value) => total + value, (a, b) => a + b).collectAsMap(),
      new Map([['a', 3], ['b', 3]]),
    );
    assert.deepEqual(await left.lookup('a'), [1, 2]);

    const grouped = await left.cogroup(right).collectAsMap();
    assert.deepEqual(grouped.get('a'), [[1, 2], ['x']]);
    assert.deepEqual(grouped.get('b'), [[3], []]);
    assert.deepEqual(grouped.get('c'), [[], ['y']]);

    const full = await left.fullOuterJoin(right).collect();
    assert.deepEqual(
      full.map(([key, [leftValue, rightValue]]) => [
        key,
        leftValue._tag === 'Some' ? leftValue.value : undefined,
        rightValue._tag === 'Some' ? rightValue.value : undefined,
      ]).sort(),
      [['a', 1, 'x'], ['a', 2, 'x'], ['b', 3, undefined], ['c', undefined, 'y']],
    );
    const sortRows = (rows) => rows.sort((leftRow, rightRow) =>
      JSON.stringify(leftRow).localeCompare(JSON.stringify(rightRow)));
    assert.deepEqual(sortRows(await left.leftOuterJoin(right).collect()), sortRows([
      ['a', [1, { _tag: 'Some', value: 'x' }]],
      ['a', [2, { _tag: 'Some', value: 'x' }]],
      ['b', [3, { _tag: 'None' }]],
    ]));
    assert.deepEqual(sortRows(await left.rightOuterJoin(right).collect()), sortRows([
      ['a', [{ _tag: 'Some', value: 1 }, 'x']],
      ['a', [{ _tag: 'Some', value: 2 }, 'x']],
      ['c', [{ _tag: 'None' }, 'y']],
    ]));

    const undefinedValue = context.parallelize([['b', undefined]], 1)
      .mapToPair((pair) => pair);
    const matchedUndefined = await left
      .filter(([key]) => key === 'b')
      .mapToPair((pair) => pair)
      .leftOuterJoin(undefinedValue)
      .collect();
    const undefinedOption = matchedUndefined[0]?.[1][1];
    assert.equal(undefinedOption?._tag, 'Some');
    if (undefinedOption?._tag === 'Some') {
      assert.equal(undefinedOption.value, undefined);
    }
    assert.deepEqual(
      (await left.subtractByKey(right).collect()).map(([key, value]) => [key, value]),
      [['b', 3]],
    );

    const values = context.parallelize([['b', 2], ['a', 3], ['b', 1], ['a', 1]], 3)
      .mapToPair((pair) => pair);
    assert.deepEqual(await values.sortByKey().collect(), [
      ['a', 3], ['a', 1], ['b', 2], ['b', 1],
    ]);
    assert.deepEqual(
      await values.repartitionAndSortWithinPartitions(
        2,
        (key) => key === 'a' ? 0 : 1,
      ).glom().collect(),
      [[['a', 3], ['a', 1]], [['b', 2], ['b', 1]]],
    );
  });
});

test('partitionBy honors a custom partitioner', async () => {
  await withContext(async (context) => {
    const partitionerContexts = [];
    const partitions = await context.parallelize([['a', 1], ['b', 2], ['c', 3]], 2)
      .mapToPair((pair) => pair)
      .partitionBy(2, (key) => {
        partitionerContexts.push([key, TaskContext.get().partitionId]);
        return key === 'b' ? 1 : 0;
      })
      .glom()
      .collect();

    assert.deepEqual(partitions, [[['a', 1], ['c', 3]], [['b', 2]]]);
    assert.deepEqual(partitionerContexts.sort(([left], [right]) => left.localeCompare(right)), [
      ['a', 0], ['b', 1], ['c', 1],
    ]);
  });
});

test('symbol keys use stable hash values without retaining symbols', () => {
  assert.equal(
    defaultPartition(Symbol('partition-key'), 17),
    defaultPartition(Symbol('partition-key'), 17),
  );
});

test('object keys keep partition hashes across serialization', () => {
  const key = {
    region: 'north',
    attributes: new Map([['priority', 3], ['active', true]]),
    observedAt: new Date('2026-12-13T12:00:00.000Z'),
  };
  const copy = deserialize(serialize(key));
  assert.equal(defaultPartition(key, 23), defaultPartition(copy, 23));
});

test('serializable object keys group by value in pair operations', async () => {
  await withContext(async (context) => {
    const north = { region: 'north' };
    const northCopy = { region: 'north' };
    const south = { region: 'south' };
    const sum = await context.parallelizePairs([
      [north, 2], [northCopy, 3], [south, 4],
    ], 3).reduceByKey((left, right) => left + right).collect();
    assert.deepEqual(
      sum.map(([key, value]) => [key.region, value]).sort(([left], [right]) => left.localeCompare(right)),
      [['north', 5], ['south', 4]],
    );
    assert.deepEqual(
      await context.parallelizePairs([[north, 1]], 1)
        .join(context.parallelizePairs([[northCopy, 2]], 1))
        .collect(),
      [[north, [1, 2]]],
    );
    assert.deepEqual(
      await context.parallelizePairs([[northCopy, 7]], 1).lookup(north),
      [7],
    );
  });
});

test('sampleByKey applies per-key fractions with deterministic seeds', async () => {
  await withContext(async (context) => {
    const pairs = context.parallelize([
      ['a', 1], ['a', 2], ['b', 3], ['c', 4],
    ], 3).mapToPair((pair) => pair);
    const fractions = new Map([['a', 1], ['b', 0]]);

    const withoutReplacement = pairs.sampleByKey(false, fractions, 73);
    fractions.set('a', 0);
    assert.equal(withoutReplacement.numPartitions, 3);
    assert.deepEqual(await withoutReplacement.collect(), [['a', 1], ['a', 2]]);

    const withReplacement = pairs.sampleByKey(
      true,
      new Map([['a', 2], ['b', 0]]),
      73,
    );
    const firstSample = await withReplacement.collect();
    assert.deepEqual(firstSample, await withReplacement.collect());
    assert.ok(firstSample.length > 0);
    assert.ok(firstSample.every(([key]) => key === 'a'));

    assert.throws(
      () => pairs.sampleByKey(false, new Map([['a', 1.1]])),
      /sampleByKey\(\)/,
    );
    assert.throws(
      () => pairs.sampleByKey(true, new Map([['a', Number.MAX_VALUE]])),
      /safe sample multiplicity range/,
    );
    assert.throws(
      () => pairs.sampleByKey(false, []),
      /fractions must be a map/,
    );
  });
});

test('sampleByKeyExact returns the requested number of samples per key', async () => {
  await withContext(async (context) => {
    const pairs = context.parallelize([
      ['a', 1], ['a', 2], ['a', 3], ['b', 4], ['b', 5], ['c', 6],
    ], 3).mapToPair((pair) => pair);
    const fractions = new Map([['a', 0.5], ['b', 0.5]]);

    const withoutReplacement = await pairs
      .sampleByKeyExact(false, fractions, 19)
      .collect();
    assert.deepEqual(
      await pairs.sampleByKeyExact(false, fractions, 19).countByKey(),
      new Map([['a', 2n], ['b', 1n]]),
    );
    assert.equal(new Set(withoutReplacement.map(([, value]) => value)).size, 3);

    const withReplacement = pairs.sampleByKeyExact(true, fractions, 19);
    const firstSample = await withReplacement.collect();
    assert.deepEqual(firstSample, await withReplacement.collect());
    assert.deepEqual(await withReplacement.countByKey(), new Map([
      ['a', 2n], ['b', 1n],
    ]));
    assert.throws(
      () => pairs.sampleByKeyExact(false, new Map([['a', 1.1]])),
      /sampleByKeyExact\(\)/,
    );
  });
});

test('combineByKey merges per-partition combiners', async () => {
  await withContext(async (context) => {
    let merged = 0;
    const taskContexts = [];
    const combined = context.parallelize([1, 2, 3, 4, 5, 6, 7, 8], 4)
      .mapToPair((value) => ['all', value])
      .combineByKey(
        (value) => {
          const task = TaskContext.get();
          taskContexts.push(['create', task.partitionId, task.stageId]);
          return value;
        },
        (left, right) => {
          const task = TaskContext.get();
          taskContexts.push(['merge-value', task.partitionId, task.stageId]);
          return left + right;
        },
        (left, right) => {
          const task = TaskContext.get();
          taskContexts.push(['merge-combiners', task.partitionId, task.stageId]);
          merged += 1;
          return left + right;
        },
        1,
      );
    const stages = context.plan(combined).stages;
    const mapStage = stages.find((stage) => stage.kind === 'shuffle-map');
    const resultStage = stages.find((stage) => stage.kind === 'result');
    const pairs = await combined.collect();

    assert.deepEqual(pairs, [['all', 36]]);
    assert.equal(merged, 3);
    const mapCallbacks = taskContexts.filter(([kind]) => kind !== 'merge-combiners');
    assert.deepEqual(
      [...new Set(mapCallbacks.map(([, partitionId]) => partitionId))].sort(),
      [0, 1, 2, 3],
    );
    assert.ok(mapCallbacks.every(([, , stageId]) => stageId === mapStage?.stageId));
    const reduceCallbacks = taskContexts.filter(([kind]) => kind === 'merge-combiners');
    assert.ok(reduceCallbacks.every(([, partitionId, stageId]) =>
      partitionId === 0 && stageId === resultStage?.stageId));
  });
});

test('cache retains evaluated partitions across actions', async () => {
  await withContext(async (context) => {
    let evaluations = 0;
    const cached = context.parallelize([1, 2, 3], 3)
      .map((value) => {
        evaluations += 1;
        return value * 2;
      })
      .cache();

    assert.equal(await cached.count(), 3n);
    assert.equal(await cached.count(), 3n);
    assert.equal(evaluations, 3);
    cached.unpersist();
    assert.equal(await cached.count(), 3n);
    assert.equal(evaluations, 6);
  });
});

test('cached actions recover independently from cancellation', async () => {
  const context = new SparkContext(new SparkConf().setMaster('local[2,1]'));
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  const ownerController = new AbortController();
  const waiterController = new AbortController();
  const actions = [];
  let evaluations = 0;
  try {
    const cached = context.parallelize([1], 1).map(async (value) => {
      evaluations += 1;
      if (evaluations === 1) {
        entered.resolve();
        await release.promise;
      }
      return value;
    }).cache();
    const owner = assert.rejects(cached.count({ signal: ownerController.signal }), /owner cancelled/);
    actions.push(owner);
    await entered.promise;
    const waiter = assert.rejects(cached.count({ signal: waiterController.signal }), /waiter cancelled/);
    const survivor = cached.count();
    void survivor.catch(() => undefined);
    actions.push(waiter, survivor);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(evaluations, 1);
    waiterController.abort(new Error('waiter cancelled'));
    await waiter;
    ownerController.abort(new Error('owner cancelled'));
    await owner;
    assert.equal(await survivor, 1n);
    assert.equal(await cached.count(), 1n);
    assert.equal(evaluations, 2);
  } finally {
    release.resolve();
    ownerController.abort();
    waiterController.abort();
    await Promise.allSettled(actions);
    await context.stop();
  }
});

test('checkpoint stores partition files and truncates the evaluated lineage', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-checkpoint-'));
  const checkpointDirectory = join(directory, 'checkpoints');
  const context = new SparkContext(new SparkConf().setMaster('local[2]'));
  try {
    context.setCheckpointDir(checkpointDirectory);
    let evaluations = 0;
    let failIfRecomputed = false;
    const values = [1n, new Map([['key', 2]])];
    const checkpointed = context.parallelize(values, 2)
      .map((value) => {
        evaluations += 1;
        if (failIfRecomputed) throw new Error('checkpoint lineage was recomputed');
        return value;
      })
      .cache();

    checkpointed.checkpoint();
    assert.equal(checkpointed.isCheckpointed(), false);
    assert.equal(checkpointed.getCheckpointFile(), null);
    assert.equal(await checkpointed.count(), 2n);
    assert.equal(evaluations, 2);
    assert.equal(checkpointed.isCheckpointed(), true);
    const checkpointFile = checkpointed.getCheckpointFile();
    assert.ok(checkpointFile);
    assert.deepEqual((await readdir(checkpointFile)).sort(), [
      '_SUCCESS', 'part-00000', 'part-00001',
    ]);
    assert.match(checkpointed.toDebugString(), /checkpointed:/);
    assert.doesNotMatch(checkpointed.toDebugString(), /ParallelCollectionRDD/);

    checkpointed.unpersist();
    failIfRecomputed = true;
    assert.deepEqual(await checkpointed.collect(), values);
    assert.equal(evaluations, 2);
  } finally {
    await context.stop();
    await rm(directory, { recursive: true, force: true });
  }
});

test('checkpoint requires a directory and commits only after successful evaluation', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-checkpoint-retry-'));
  const context = new SparkContext(new SparkConf().setMaster('local[2]'));
  try {
    const values = context.parallelize([1, 2], 2);
    values.checkpoint();
    await assert.rejects(values.count(), /setCheckpointDir/);
    assert.equal(values.isCheckpointed(), false);

    const checkpointDirectory = join(directory, 'checkpoints');
    context.setCheckpointDir(checkpointDirectory);
    assert.equal(context.getCheckpointDir(), checkpointDirectory);
    assert.equal(await values.count(), 2n);
    assert.equal(values.isCheckpointed(), true);
    const directoriesBefore = (await readdir(checkpointDirectory)).sort();

    let evaluations = 0;
    let shouldFailDuringCheckpoint = true;
    const retried = context.parallelize([1, 2], 2).map((value) => {
      evaluations += 1;
      if (shouldFailDuringCheckpoint && value === 2 && evaluations > 2) {
        throw new Error('checkpoint partition failed');
      }
      return value;
    });
    retried.checkpoint();
    await assert.rejects(retried.collect(), /checkpoint partition failed/);
    assert.equal(retried.isCheckpointed(), false);
    assert.equal(retried.getCheckpointFile(), null);
    assert.deepEqual((await readdir(checkpointDirectory)).sort(), directoriesBefore);

    shouldFailDuringCheckpoint = false;
    assert.deepEqual(await retried.collect(), [1, 2]);
    assert.equal(retried.isCheckpointed(), true);
  } finally {
    await context.stop();
    await rm(directory, { recursive: true, force: true });
  }
});

test('concurrent checkpoint actions wait and recover from owner cancellation', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-checkpoint-concurrent-'));
  const context = new SparkContext(new SparkConf().setMaster('local[2]'));
  const checkpointStarted = Promise.withResolvers();
  const waitersEvaluated = Promise.withResolvers();
  const release = Promise.withResolvers();
  const ownerController = new AbortController();
  const waiterController = new AbortController();
  const actions = [];
  try {
    context.setCheckpointDir(directory);
    let evaluations = 0;
    const values = context.parallelize([1], 1).map(async (value) => {
      evaluations += 1;
      if (evaluations === 2) {
        checkpointStarted.resolve();
        await release.promise;
      }
      if (evaluations === 4) waitersEvaluated.resolve();
      return value;
    });
    values.checkpoint();

    const owner = assert.rejects(values.count({ signal: ownerController.signal }), /owner cancelled/);
    actions.push(owner);
    await checkpointStarted.promise;
    const cancelled = assert.rejects(
      values.count({ signal: waiterController.signal }),
      /waiter cancelled/,
    );
    actions.push(cancelled);
    let completed = false;
    const survivor = values.count().then((count) => {
      completed = true;
      return count;
    });
    actions.push(survivor);
    await waitersEvaluated.promise;
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(completed, false);

    waiterController.abort(new Error('waiter cancelled'));
    await cancelled;
    ownerController.abort(new Error('owner cancelled'));
    await owner;
    assert.equal(await survivor, 1n);
    assert.equal(values.isCheckpointed(), true);
    assert.deepEqual(await values.collect(), [1]);
  } finally {
    release.resolve();
    ownerController.abort();
    waiterController.abort();
    await Promise.allSettled(actions);
    await context.stop();
    await rm(directory, { recursive: true, force: true });
  }
});

test('take, first, reduce, fold, and aggregate handle empty and nested values', async () => {
  await withContext(async (context) => {
    const rdd = context.parallelize([1, 2, 3, 4], 3);
    assert.deepEqual(await rdd.take(2), [1, 2]);
    assert.equal(await rdd.first(), 1);
    assert.equal(await rdd.reduce((left, right) => left + right), 10);
    assert.equal(await rdd.fold(5, (left, right) => left + right), 30);
    assert.deepEqual(
      await rdd.aggregate({ values: [] }, (acc, value) => ({
        values: [...acc.values, value],
      }), (left, right) => ({ values: [...left.values, ...right.values] })),
      { values: [1, 2, 3, 4] },
    );
    assert.equal(await context.emptyRDD().isEmpty(), true);
    await assert.rejects(context.emptyRDD().first(), (error) =>
      error instanceof SparkError && error.code === 'EMPTY_RDD');
  });
});

test('emptyRDD has no partitions while parallelize preserves requested empty partitions', async () => {
  await withContext(async (context) => {
    const empty = context.emptyRDD();
    assert.equal(empty.numPartitions, 0);
    assert.deepEqual(await empty.collect(), []);
    assert.equal(await empty.count(), 0n);
    assert.equal(await empty.treeAggregate(5, (sum, value) => sum + value, (a, b) => a + b), 5);
    assert.deepEqual(await empty.map((value) => value).collect(), []);

    const distinct = empty.distinct();
    assert.equal(distinct.numPartitions, 1);
    assert.deepEqual(await distinct.collect(), []);
    assert.deepEqual(await empty.sortBy((value) => value).collect(), []);
    assert.deepEqual(await empty.groupBy((value) => value).collect(), []);
    assert.deepEqual(await empty.subtract(context.emptyRDD()).collect(), []);
    assert.deepEqual(await empty.intersection(context.emptyRDD()).collect(), []);

    const pairs = empty.mapToPair((value) => [value, value]);
    assert.equal(pairs.reduceByKey((left, right) => left + right).numPartitions, 1);
    assert.deepEqual(await pairs.join(context.emptyRDD().mapToPair((value) => [value, value])).collect(), []);

    assert.equal(context.emptyRDD(2).numPartitions, 2);
    assert.deepEqual(await context.emptyRDD(2).glom().collect(), [[], []]);
    assert.equal(context.parallelize([], 2).numPartitions, 2);
    assert.deepEqual(await context.parallelize([], 2).glom().collect(), [[], []]);
    assert.throws(() => context.parallelize([], 0), /positive safe integer/);
  });
});

test('zero-partition RDDs checkpoint and save empty outputs', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-empty-output-'));
  try {
    await withContext(async (context) => {
      context.setCheckpointDir(join(directory, 'checkpoints'));
      const empty = context.emptyRDD();
      empty.checkpoint();

      assert.equal(await empty.count(), 0n);
      assert.equal(empty.isCheckpointed(), true);
      const checkpointFile = empty.getCheckpointFile();
      assert.ok(checkpointFile);
      assert.deepEqual(await readdir(checkpointFile), ['_SUCCESS']);

      const output = join(directory, 'output');
      await empty.saveAsTextFile(output);
      assert.deepEqual(await readdir(output), ['_SUCCESS']);
    });
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('treeAggregate and treeReduce combine partition results in order', async () => {
  await withContext(async (context) => {
    const values = context.parallelize([1, 2, 3, 4], 3);
    const combined = await values.treeAggregate(
      [],
      async (items, value) => {
        await Promise.resolve();
        items.push(value);
        return items;
      },
      (left, right) => [...left, ...right],
      2,
    );
    assert.deepEqual(combined, [1, 2, 3, 4]);
    assert.equal(
      await values.treeAggregate(10, (sum, value) => sum + value, (a, b) => a + b),
      await values.aggregate(10, (sum, value) => sum + value, (a, b) => a + b),
    );
    assert.equal(await values.treeReduce((left, right) => left + right), 10);
    await assert.rejects(
      values.treeAggregate(0, (sum, value) => sum + value, (a, b) => a + b, 0),
      { code: 'INVALID_ARGUMENT' },
    );
    await assert.rejects(
      context.emptyRDD().treeReduce((left, right) => left + right),
      { code: 'EMPTY_RDD' },
    );
  });
});

test('countByValue merges partition counts and retries failed partitions', async () => {
  await withContext(async (context) => {
    let failOnce = true;
    const values = context.parallelize(['a', 'b', 'a', 'c'], 3).map((value) => {
      if (value === 'b' && failOnce) {
        failOnce = false;
        throw new Error('retry this partition');
      }
      return value;
    });

    assert.deepEqual(await values.countByValue(), new Map([
      ['a', 2n], ['b', 1n], ['c', 1n],
    ]));
  }, 'local[2, 4]');
});

test('countByValue groups serializable values across partitions', async () => {
  await withContext(async (context) => {
    const counts = await context.parallelize([
      { region: 'north' }, { region: 'south' }, { region: 'north' },
    ], 3).countByValue();
    assert.deepEqual([...counts], [
      [{ region: 'north' }, 2n], [{ region: 'south' }, 1n],
    ]);
  });
});

test('collectAsMap uses value equality for serializable keys', async () => {
  await withContext(async (context) => {
    const result = await context.parallelizePairs([
      [{ region: 'north' }, 1],
      [{ region: 'south' }, 2],
      [{ region: 'north' }, 3],
    ], 3).collectAsMap();
    assert.deepEqual([...result], [[{ region: 'north' }, 3], [{ region: 'south' }, 2]]);
  });
});

test('empty takes honor cancellation and stopped contexts', async () => {
  const context = new SparkContext(new SparkConf().setMaster('local[1]'));
  const empty = context.emptyRDD();
  const controller = new AbortController();
  controller.abort(new Error('take cancelled'));
  await assert.rejects(empty.take(1, { signal: controller.signal }), /take cancelled/);
  await context.stop();
  await assert.rejects(empty.take(1), { code: 'CONTEXT_STOPPED' });
  await assert.rejects(empty.first(), { code: 'CONTEXT_STOPPED' });
});

test('large takes and shuffle partitions avoid argument limits', async () => {
  await withContext(async (context) => {
    const size = 160_000;
    const values = context.range(0, size, 1, 1);
    const taken = await values.take(size);
    assert.equal(taken.length, size);
    assert.equal(taken.at(-1), size - 1);

    const pairs = values.mapToPair((value) => [0, value]);
    assert.equal(await pairs.partitionBy(1).count(), BigInt(size));
    assert.equal(await pairs.repartitionAndSortWithinPartitions(1).count(), BigInt(size));
  });
});

test('groupByKey combines large groups across partitions', async () => {
  await withContext(async (context) => {
    const size = 20_000;
    const groups = await context.range(0, size, 1, 4)
      .mapToPair((value) => ['key', value])
      .groupByKey(2)
      .collect();
    assert.equal(groups.length, 1);
    assert.equal(groups[0][1].length, size);
    assert.equal(groups[0][1][0], 0);
    assert.equal(groups[0][1].at(-1), size - 1);
  });
});

test('zipWithIndex evaluates a single partition once', async () => {
  await withContext(async (context) => {
    let evaluations = 0;
    const values = context.parallelize([4, 5], 1).map((value) => {
      evaluations += 1;
      return value;
    });
    assert.deepEqual(await values.zipWithIndex().collect(), [[4, 0n], [5, 1n]]);
    assert.equal(evaluations, 2);
  });
});

test('union keeps each parent partition in collection order', async () => {
  await withContext(async (context) => {
    const left = context.parallelize([1, 2, 3], 2);
    const right = context.parallelize([4, 5], 2);
    assert.deepEqual(await left.union(right).collect(), [1, 2, 3, 4, 5]);
    assert.deepEqual(await Array.fromAsync(left.toLocalIterator()), [1, 2, 3]);
  });
});

test('SparkContext.union combines an iterable and validates its parents', async () => {
  await withContext(async (context) => {
    const combined = context.union([
      context.parallelize([1, 2], 2),
      context.parallelize([], 2),
      context.parallelize([3, 4, 5], 3),
    ]);

    assert.equal(combined.numPartitions, 7);
    assert.deepEqual(await combined.glom().collect(), [
      [1], [2], [], [], [3], [4], [5],
    ]);
    assert.equal(context.union([]).numPartitions, 0);

    const otherContext = new SparkContext(new SparkConf().setMaster('local[1]'));
    try {
      assert.throws(
        () => context.union([context.emptyRDD(), otherContext.emptyRDD()]),
        /same SparkContext/,
      );
    } finally {
      await otherContext.stop();
    }
  });
});

test('toLocalIterator retries a failed partition before yielding it', async () => {
  await withContext(async (context) => {
    let attempts = 0;
    const values = context.parallelize([0, 1, 2], 2).map((value) => {
      if (value === 0) {
        attempts += 1;
        if (attempts === 1) throw new Error('retry this partition');
      }
      return value;
    });

    assert.deepEqual(await Array.fromAsync(values.toLocalIterator()), [0, 1, 2]);
    assert.equal(attempts, 2);
  }, 'local[2, 4]');
});

test('coalesce, repartition, and sortBy preserve partition semantics', async () => {
  await withContext(async (context) => {
    const rdd = context.parallelize([5, 1, 4, 2, 3], 2);
    assert.deepEqual(await rdd.coalesce(1).glom().collect(), [[5, 1, 4, 2, 3]]);
    assert.deepEqual(await rdd.repartition(3).glom().collect(), [[5, 2], [1, 3], [4]]);
    assert.deepEqual(await rdd.sortBy((value) => value, true, 2).collect(), [1, 2, 3, 4, 5]);
  });
});

test('zip, cartesian, zip indices, ordered actions, and set operations work across partitions', async () => {
  await withContext(async (context) => {
    const left = context.parallelize([1, 2, 3, 4], 2);
    const right = context.parallelize(['a', 'b', 'c', 'd'], 2);
    assert.deepEqual(await left.zip(right).collect(), [
      [1, 'a'], [2, 'b'], [3, 'c'], [4, 'd'],
    ]);
    let leftRead = 0;
    let rightRead = 0;
    const firstPair = await context.parallelize([1, 2, 3], 1)
      .map((value) => {
        leftRead += 1;
        return value;
      })
      .zip(context.parallelize(['a', 'b', 'c'], 1).map((value) => {
        rightRead += 1;
        return value;
      }))
      .take(1);
    assert.deepEqual(firstPair, [[1, 'a']]);
    assert.equal(leftRead, 1);
    assert.equal(rightRead, 1);
    await assert.rejects(
      context.parallelize([1, 2], 2)
        .zip(context.parallelize(['a'], 2))
        .collect(),
      /unequal row counts/,
    );
    assert.deepEqual(await context.parallelize([1, 2], 2)
      .cartesian(context.parallelize(['x', 'y'], 2)).collect(), [
      [1, 'x'], [1, 'y'], [2, 'x'], [2, 'y'],
    ]);
    assert.deepEqual(await left.zipWithIndex().collect(), [
      [1, 0n], [2, 1n], [3, 2n], [4, 3n],
    ]);
    assert.deepEqual(await left.zipWithUniqueId().collect(), [
      [1, 0n], [2, 2n], [3, 1n], [4, 3n],
    ]);

    const unordered = context.parallelize([4, 1, 5, 2, 3], 3);
    assert.deepEqual(await unordered.takeOrdered(2), [1, 2]);
    assert.deepEqual(await unordered.top(2), [5, 4]);
    assert.equal(await unordered.min(), 1);
    assert.equal(await unordered.max(), 5);
    const specialNumbers = await context.parallelize([0, -0, NaN, 3, -1], 2)
      .takeOrdered(5);
    assert.deepEqual(specialNumbers.slice(0, 1), [-1]);
    assert.equal(Object.is(specialNumbers[1], -0), true);
    assert.equal(Object.is(specialNumbers[2], 0), true);
    assert.equal(specialNumbers[3], 3);
    assert.equal(Number.isNaN(specialNumbers[4]), true);
    const juneDates = [
      new Date('2024-06-03T00:00:00Z'),
      new Date('2024-06-02T00:00:00Z'),
    ];
    assert.deepEqual(
      await context.parallelize(juneDates, 2).takeOrdered(2),
      [juneDates[1], juneDates[0]],
    );
    const invalidDate = new Date(Number.NaN);
    assert.deepEqual(
      await context.parallelize([invalidDate, juneDates[0]], 1).takeOrdered(2),
      [juneDates[0], invalidDate],
    );
    assert.deepEqual(
      await context.parallelize(juneDates, 2)
        .mapToPair((date) => [date, date])
        .sortByKey()
        .keys()
        .collect(),
      [juneDates[1], juneDates[0]],
    );
    assert.deepEqual([...await context.parallelize([1, 2, 1, 3, 2], 3).countByValue()], [
      [1, 2n], [2, 2n], [3, 1n],
    ]);
    assert.deepEqual(
      await context.parallelize([1, 1, 2, 3], 2)
        .intersection(context.parallelize([1, 3], 1)).collect(),
      [1, 3],
    );
    assert.deepEqual(
      await context.parallelize([1, 1, 2, 3], 2)
        .subtract(context.parallelize([1, 3], 1), 3).collect(),
      [2],
    );
  });
});

test('zipPartitions processes matching partitions with different row counts', async () => {
  await withContext(async (context) => {
    const left = context.parallelize([1, 2, 3], 2);
    const right = context.parallelize(['a', 'b', 'c', 'd'], 2);
    const zipped = left.zipPartitions(right, async (leftValues, rightValues) => {
      const leftRows = await Array.fromAsync(leftValues);
      const rightRows = await Array.fromAsync(rightValues);
      return [[leftRows.length, rightRows.length]];
    });

    assert.deepEqual(await zipped.collect(), [[1, 2], [2, 2]]);
    assert.throws(
      () => left.zipPartitions(context.parallelize([1], 1), () => []),
      /same partition count/,
    );
  });
});

test('sample and randomSplit are repeatable with a seed', async () => {
  await withContext(async (context) => {
    const source = context.parallelize(Array.from({ length: 100 }, (_, index) => index), 4);
    assert.deepEqual(
      await source.sample(false, 0.25, 31).collect(),
      await source.sample(false, 0.25, 31).collect(),
    );
    assert.notDeepEqual(
      await source.sample(false, 0.5, 31).collect(),
      await source.sample(false, 0.5, 31 + 2 ** 32).collect(),
    );
    assert.notDeepEqual(
      await source.sample(false, 0.5, 0).collect(),
      await source.sample(false, 0.5, 2 ** 32 + 1).collect(),
    );
    assert.equal(
      await context.parallelize([1], 1).sample(true, 50, 123).count(),
      51n,
    );
    assert.throws(() => source.sample(false, 1.1), /sample\(\)/);
    assert.doesNotThrow(() => source.sample(true, 1.1));
    assert.throws(
      () => source.sample(true, Number.MAX_VALUE),
      /safe sample multiplicity range/,
    );
    const first = source.randomSplit([1, 2, 1], 45);
    const second = source.randomSplit([1, 2, 1], 45);
    const firstValues = await Promise.all(first.map((split) => split.collect()));
    const secondValues = await Promise.all(second.map((split) => split.collect()));
    assert.deepEqual(firstValues, secondValues);
    assert.deepEqual(firstValues.flat().sort((left, right) => left - right),
      Array.from({ length: 100 }, (_, index) => index));

    const largeWeights = source.randomSplit([1e308, 1e308], 46);
    const largeWeightValues = await Promise.all(
      largeWeights.map((split) => split.collect()),
    );
    assert.deepEqual(
      largeWeightValues.flat().sort((left, right) => left - right),
      Array.from({ length: 100 }, (_, index) => index),
    );
  });
});

test('takeSample returns a fixed-size seeded sample', async () => {
  await withContext(async (context) => {
    const source = context.parallelize(Array.from({ length: 10 }, (_, index) => index), 3);
    const withoutReplacement = await source.takeSample(false, 5, 129);
    assert.deepEqual(withoutReplacement, await source.takeSample(false, 5, 129));
    assert.equal(withoutReplacement.length, 5);
    assert.equal(new Set(withoutReplacement).size, 5);
    assert.ok(withoutReplacement.every((value) => value >= 0 && value < 10));

    let scannedValues = 0;
    const scanned = context.parallelize(Array.from({ length: 10 }, (_, index) => index), 3)
      .map((value) => {
        scannedValues += 1;
        return value;
      });
    const withReplacement = await scanned.takeSample(true, 20, 81);
    assert.deepEqual(withReplacement, await source.takeSample(true, 20, 81));
    assert.equal(withReplacement.length, 20);
    assert.ok(withReplacement.every((value) => value >= 0 && value < 10));
    assert.equal(scannedValues, 20);
    assert.equal((await source.takeSample(false, 20, 1)).length, 10);
    assert.deepEqual(await context.emptyRDD().takeSample(true, 5, 1), []);
    await assert.rejects(source.takeSample(false, 1, 1, {
      signal: AbortSignal.abort(new Error('cancelled sample')),
    }), /cancelled sample/);
  });
});

test('lineage reports dependencies and cached state', async () => {
  await withContext(async (context) => {
    const rdd = context.parallelize([1, 2], 2)
      .map((value) => value + 1)
      .cache()
      .setName('named-values');
    assert.equal(rdd.name, 'named-values');
    const debug = rdd.toDebugString();
    assert.match(debug, /named-values/);
    assert.match(debug, /ParallelCollectionRDD/);
    assert.match(debug, /cached/);
  });
});

test('job planning splits the lineage at shuffle dependencies', async () => {
  await withContext(async (context) => {
    const rdd = context.parallelize(['a', 'b', 'a'], 3)
      .mapToPair((key) => [key, 1])
      .reduceByKey((left, right) => left + right, 2)
      .map(([key, count]) => `${key}:${count}`);
    const plan = context.plan(rdd);

    assert.equal(plan.rddId, rdd.id);
    assert.deepEqual(plan.stages.map(({ kind }) => kind), ['shuffle-map', 'result']);
    assert.equal(plan.stages[0].numTasks, 3);
    assert.equal(plan.stages[1].numTasks, 2);
    assert.deepEqual(plan.stages[1].parentStageIds, [plan.stages[0].stageId]);
  });
});

test('shuffle inputs keep source partition context and retry accounting', async () => {
  await withContext(async (context) => {
    const accumulator = context.longAccumulator('shuffle-inputs');
    const attempts = new Map();
    const rdd = context.parallelize([10, 20, 30, 40], 2)
      .mapToPair((value) => {
        const task = TaskContext.get();
        const seen = attempts.get(value) ?? [];
        seen.push({
          partitionId: task.partitionId,
          stageId: task.stageId,
          attempt: task.attemptNumber,
        });
        attempts.set(value, seen);
        accumulator.add(1);
        if (value === 30 && task.attemptNumber === 0) {
          throw new Error('retry shuffle source partition');
        }
        return [task.partitionId, value];
      })
      .reduceByKey((left, right) => left + right, 2);
    const shuffleStage = context.plan(rdd).stages.find((stage) =>
      stage.kind === 'shuffle-map');

    assert.deepEqual(await rdd.collect(), [[0, 30], [1, 70]]);
    assert.equal(shuffleStage?.stageId, 0);
    assert.deepEqual(attempts.get(10), [
      { partitionId: 0, stageId: 0, attempt: 0 },
    ]);
    assert.deepEqual(attempts.get(30), [
      { partitionId: 1, stageId: 0, attempt: 0 },
      { partitionId: 1, stageId: 0, attempt: 1 },
    ]);
    assert.deepEqual(attempts.get(40), [
      { partitionId: 1, stageId: 0, attempt: 1 },
    ]);
    assert.equal(accumulator.value(), 4n);
  }, 'local[2, 4]');
});

test('TaskContext remains available through async callbacks', async () => {
  await withContext(async (context) => {
    const partitions = await context.parallelize([0, 1, 2, 3], 4)
      .map(async () => {
        await Promise.resolve();
        return TaskContext.get().partitionId;
      })
      .collect();
    assert.deepEqual(partitions, [0, 1, 2, 3]);
    assert.equal(TaskContext.getOptional(), undefined);
  });
});

test('failed tasks retry with increasing attempt numbers', async () => {
  await withContext(async (context) => {
    let attempts = 0;
    const seenAttempts = [];
    const result = await context.parallelize([7], 1)
      .map(() => {
        seenAttempts.push(TaskContext.get().attemptNumber);
        attempts += 1;
        if (attempts < 3) throw new Error('retry this task');
        return 7;
      })
      .collect();

    assert.deepEqual(result, [7]);
    assert.deepEqual(seenAttempts, [0, 1, 2]);
  }, 'local[2, 4]');
});

test('LongAccumulator commits successful task attempts only', async () => {
  await withContext(async (context) => {
    const accumulator = context.longAccumulator('processed-values');
    const retries = new Map();
    const attempts = new Map();
    assert.equal(accumulator.isZero(), true);

    const values = await context.parallelize([1, 2, 3, 4], 2)
      .map((value) => {
        accumulator.add(1n);
        attempts.set(value, (attempts.get(value) ?? 0) + 1);
        const attempt = TaskContext.get().attemptNumber;
        if (value === 1 && attempt === 0) throw new Error('retry after update');
        retries.set(value, (retries.get(value) ?? 0) + 1);
        return value;
      })
      .collect();

    assert.deepEqual(values, [1, 2, 3, 4]);
    assert.equal(attempts.get(1), 2);
    assert.equal(retries.get(1), 1);
    assert.equal(accumulator.value(), 4n);
    assert.equal(accumulator.sum(), 4n);
    assert.equal(accumulator.count(), 4n);
    assert.equal(accumulator.avg(), 1);
    accumulator.add(6);
    assert.equal(accumulator.value(), 10n);
    accumulator.reset();
    assert.equal(accumulator.isZero(), true);

    const taskValues = [];
    await context.parallelize([1, 2], 1)
      .map((value) => {
        accumulator.add(value);
        taskValues.push(accumulator.value());
        return value;
      })
      .collect();
    assert.deepEqual(taskValues, [1n, 3n]);
    assert.equal(accumulator.value(), 3n);
    accumulator.reset();

    const iteratorAccumulator = context.longAccumulator();
    for await (const _value of context.parallelize([5, 6, 7], 2)
      .map((value) => {
        iteratorAccumulator.add(1n);
        return value;
      })
      .toLocalIterator()) {
      // Consume each completed partition.
    }
    assert.equal(iteratorAccumulator.value(), 3n);
  }, 'local[2, 4]');
});

test('DoubleAccumulator collects task values and computes average', async () => {
  await withContext(async (context) => {
    const accumulator = context.doubleAccumulator('fractions');
    assert.equal(accumulator.isZero(), true);
    await context.parallelize([0.5, 1.5, 2.5], 2)
      .foreach((value) => accumulator.add(value));
    assert.equal(accumulator.value(), 4.5);
    assert.equal(accumulator.sum(), 4.5);
    assert.equal(accumulator.count(), 3n);
    assert.equal(accumulator.avg(), 1.5);
    accumulator.reset();
    assert.equal(Number.isNaN(accumulator.avg()), true);
  });
});

test('broadcast values are shared until destroyed or the context stops', async () => {
  assert.throws(() => new Broadcast(), { code: 'INVALID_ARGUMENT' });
  await withContext(async (context) => {
    const lookup = context.broadcast(new Map([['a', 1], ['b', 2]]));
    assert.equal(lookup.value.get('b'), 2);
    assert.equal(lookup.unpersist(), lookup);
    assert.deepEqual(
      await context.parallelize(['a', 'b', 'c'], 3)
        .map((key) => lookup.value.get(key) ?? 0)
        .collect(),
      [1, 2, 0],
    );
    lookup.destroy();
    assert.equal(lookup.isDestroyed, true);
    assert.throws(() => lookup.value, { code: 'BROADCAST_DESTROYED' });
    lookup.destroy();
  });

  const context = new SparkContext(new SparkConf().setMaster('local[1]'));
  const broadcast = context.broadcast('value');
  await context.stop();
  assert.equal(broadcast.isDestroyed, true);
  assert.throws(() => broadcast.value, { code: 'BROADCAST_DESTROYED' });
});

test('context validates masters, rejects stopped actions, and cancels active jobs', async () => {
  assert.throws(
    () => new SparkContext(new SparkConf().setMaster('yarn')),
    (error) => error instanceof SparkError && error.code === 'UNSUPPORTED_MASTER',
  );

  const stopped = new SparkContext();
  const rdd = stopped.parallelize([1], 1);
  await stopped.stop();
  await assert.rejects(rdd.collect(), (error) =>
    error instanceof SparkError && error.code === 'CONTEXT_STOPPED');
  await assert.rejects(rdd.take(0), (error) =>
    error instanceof SparkError && error.code === 'CONTEXT_STOPPED');
  await assert.rejects(rdd.takeOrdered(0), (error) =>
    error instanceof SparkError && error.code === 'CONTEXT_STOPPED');
  assert.throws(() => rdd.map((value) => value), (error) =>
    error instanceof SparkError && error.code === 'CONTEXT_STOPPED');

  const active = new SparkContext(new SparkConf().setMaster('local[1]'));
  const pending = active.parallelize([1], 1)
    .map(async (value) => {
      await new Promise((resolve) => setTimeout(resolve, 10));
      return value;
    })
    .collect();
  const rejected = assert.rejects(pending, (error) => error instanceof Error);
  await new Promise((resolve) => setTimeout(resolve, 1));
  await active.stop();
  await rejected;
});

test('context stop waits for blocked asynchronous callbacks', async () => {
  const context = new SparkContext(new SparkConf().setMaster('local[1]'));
  let markStarted;
  const started = new Promise((resolve) => {
    markStarted = resolve;
  });
  const release = Promise.withResolvers();
  const pending = context.parallelize([1], 1)
    .map(async (value) => {
      markStarted();
      await release.promise;
      return value;
    })
    .collect();

  await started;
  const rejected = assert.rejects(pending, (error) => error.code === 'CONTEXT_STOPPED');
  let stopped = false;
  const stopping = context.stop().then(() => { stopped = true; });
  await rejected;
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(stopped, false);
  release.resolve();
  await stopping;

  const actionContext = new SparkContext(new SparkConf().setMaster('local[1]'));
  let markActionStarted;
  const actionStarted = new Promise((resolve) => {
    markActionStarted = resolve;
  });
  const actionRelease = Promise.withResolvers();
  const pendingAction = actionContext.parallelize([1], 1).foreach(async () => {
    markActionStarted();
    await actionRelease.promise;
  });
  await actionStarted;
  const actionRejected = assert.rejects(
    pendingAction,
    (error) => error.code === 'CONTEXT_STOPPED',
  );
  const actionStopping = actionContext.stop();
  await actionRejected;
  actionRelease.resolve();
  await actionStopping;
});

test('a task can await context shutdown', async () => {
  const context = new SparkContext(new SparkConf().setMaster('local[1]'));
  try {
    await assert.rejects(
      context.parallelize([1], 1).map(async (value) => {
        await context.stop();
        return value;
      }).collect(),
      (error) => error.code === 'CONTEXT_STOPPED',
    );
  } finally {
    await context.stop();
  }
});

test('a failed partition cancels iteration in other partition tasks', async () => {
  await withContext(async (context) => {
    let completed = 0;
    await assert.rejects(
      context.parallelize(Array.from({ length: 200 }, (_, index) => index), 2)
        .foreach(async (value) => {
          if (value === 0) throw new Error('stop the job');
          completed += 1;
          await Promise.resolve();
        }),
      /stop the job/,
    );
    assert.ok(completed < 199, `expected task cancellation; processed ${completed} values`);
  }, 'local[2]');
});

test('textFile, wholeTextFiles, binaryFiles, and saveAsTextFile use local files', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-typescript-'));
  const input = join(directory, 'input');
  const nested = join(input, 'nested');
  const output = join(directory, 'output');
  const spark = new SparkContext(new SparkConf().setMaster('local[4, 4]'));
  try {
    await mkdir(nested, { recursive: true });
    await writeFile(join(input, 'a.txt'), 'one\ntwo\n', 'utf8');
    await writeFile(join(nested, 'b.txt'), 'three\r\nfour', 'utf8');
    await writeFile(join(input, '_SUCCESS'), '', 'utf8');
    const lineEndings = join(directory, 'line-endings.txt');
    await writeFile(lineEndings, 'α\rββ\n終\r\n', 'utf8');

    assert.equal(spark.defaultParallelism, 4);
    assert.equal(spark.defaultMinPartitions, 2);
    assert.equal(spark.textFile(input).numPartitions, 4);
    assert.equal(spark.wholeTextFiles(input).numPartitions, 2);
    assert.equal(spark.binaryFiles(join(input, 'a.txt')).numPartitions, 2);
    assert.deepEqual(
      await spark.textFile(input, 3).collect(),
      ['one', 'two', 'three', 'four'],
    );
    assert.deepEqual(
      await spark.textFile(input, 3).glom().collect(),
      [['one', 'two'], ['three'], ['four']],
    );
    assert.deepEqual(await spark.textFile(lineEndings, 3).collect(), ['α', 'ββ', '終']);
    const whole = await spark.wholeTextFiles(input, 2).collect();
    assert.deepEqual(
      whole.map(([path, contents]) => [basename(path), contents]),
      [['a.txt', 'one\ntwo\n'], ['b.txt', 'three\r\nfour']],
    );
    const binary = await spark.binaryFiles(join(input, 'a.txt'), 1).collect();
    assert.equal(new TextDecoder().decode(binary[0][1]), 'one\ntwo\n');

    await spark.parallelize(['alpha', 'beta', 'gamma'], 2)
      .saveAsTextFile(output);
    const parts = (await readdir(output)).filter((name) => name.startsWith('part-'));
    assert.deepEqual(parts, ['part-00000', 'part-00001']);
    assert.equal(await readFile(join(output, '_SUCCESS'), 'utf8'), '');
    assert.deepEqual(await spark.textFile(output, 2).collect(), ['alpha', 'beta', 'gamma']);

    const retryOutput = join(directory, 'retry-output');
    const failedValues = new Set();
    await spark.parallelize(['alpha', 'beta', 'gamma', 'delta'], 2)
      .saveAsTextFile(retryOutput, {
        stringify(value) {
          if (value === 'beta' && !failedValues.has(value)) {
            failedValues.add(value);
            throw new Error('retry this output partition');
          }
          return value;
        },
      });
    assert.deepEqual((await readdir(retryOutput)).sort(), [
      '_SUCCESS', 'part-00000', 'part-00001',
    ]);
    assert.deepEqual(
      await spark.textFile(retryOutput, 2).collect(),
      ['alpha', 'beta', 'gamma', 'delta'],
    );

    await assert.rejects(
      spark.parallelize(['later'], 1).saveAsTextFile(output),
      { code: 'EEXIST' },
    );
  } finally {
    await spark.stop();
    await rm(directory, { recursive: true, force: true });
  }
});

test('pipe streams each partition through a child process', async () => {
  await withContext(async (context) => {
    const uppercase = context.parallelize(['one', 'two', 'three'], 2).pipe([
      process.execPath,
      '-e',
      'process.stdin.setEncoding("utf8");let s="";process.stdin.on("data",x=>s+=x);process.stdin.on("end",()=>process.stdout.write(s.toUpperCase()))',
    ]);
    assert.deepEqual(await uppercase.collect(), ['ONE', 'TWO', 'THREE']);

    const decorated = context.parallelize(['a', 'b'], 2).pipe([
      process.execPath,
      '-e',
      'process.stdin.setEncoding("utf8");let s="";process.stdin.on("data",x=>s+=x);process.stdin.on("end",()=>process.stdout.write(process.env.PIPE_PREFIX+s.toUpperCase()))',
    ], {
      env: { PIPE_PREFIX: '!' },
      bufferSize: 1,
      printPipeContext: async (writeLine) => writeLine('context'),
      printRDDElement: async (value, writeLine) => writeLine(value),
    });
    assert.deepEqual(await decorated.collect(), [
      '!CONTEXT', 'A', '!CONTEXT', 'B',
    ]);

    assert.deepEqual(
      await context.emptyRDD(2).pipe([
        process.execPath,
        '-e',
        'console.log("empty")',
      ]).collect(),
      ['empty', 'empty'],
    );
    assert.deepEqual(
      await context.emptyRDD(1).pipe(`${process.execPath} -p 1+2`).collect(),
      ['3'],
    );
    assert.notEqual(
      await context.emptyRDD(1).pipe([
        process.execPath,
        '-e',
        'process.stdout.write(process.cwd())',
      ], { separateWorkingDir: true }).first(),
      process.cwd(),
    );

    await assert.rejects(
      context.emptyRDD(1).pipe([
        process.execPath,
        '-e',
        'process.stderr.write("pipe failed");process.exit(7)',
      ]).collect(),
      /exited with code 7: pipe failed/,
    );

    await assert.rejects(
      context.emptyRDD(1).pipe([
        process.execPath,
        '-e',
        '',
      ], { encoding: 'base64' }).collect(),
      /does not support encoding base64/,
    );

    const directoriesBefore = (await readdir(tmpdir())).filter((name) =>
      name.startsWith('spark-pipe-'),
    );
    await assert.rejects(
      context.emptyRDD(1).pipe(['\0'], { separateWorkingDir: true }).collect(),
    );
    assert.deepEqual(
      (await readdir(tmpdir())).filter((name) => name.startsWith('spark-pipe-')),
      directoriesBefore,
    );
  });
});

test('pipe terminates the child process when its Spark task is cancelled', async () => {
  await withContext(async (context) => {
    const controller = new AbortController();
    const pending = context.parallelize(['value'], 1).pipe([
      process.execPath,
      '-e',
      'setTimeout(()=>{},30000)',
    ]).collect({ signal: controller.signal });
    const timer = setTimeout(
      () => controller.abort(new Error('cancel pipe process')),
      30,
    );
    try {
      await assert.rejects(pending, /cancel pipe process/);
    } finally {
      clearTimeout(timer);
    }
  });
});

test('pipe closes its input task when a downstream action stops early', async () => {
  await withContext(async (context) => {
    let processed = 0;
    let release;
    const blocked = new Promise((resolve) => { release = resolve; });
    try {
      const first = await context.parallelize(Array.from({ length: 1000 }, (_, i) => i), 1)
        .map(async (value) => {
          processed += 1;
          if (value > 0) await blocked;
          return value;
        })
        .pipe([
          process.execPath,
          '-e',
          'const rl=require("node:readline").createInterface({input:process.stdin});rl.once("line",line=>{console.log(line);process.exit(0)})',
        ], { bufferSize: 1 })
        .take(1, { signal: AbortSignal.timeout(10000) });
      assert.deepEqual(first, ['0']);
      assert.ok(processed <= 2, `expected early stop, processed ${processed} values`);
    } finally {
      release();
    }
  });
});
