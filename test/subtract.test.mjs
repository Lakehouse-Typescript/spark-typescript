import assert from 'node:assert/strict';
import test from 'node:test';

import {
  defaultPartition, HashPartitioner, SparkConf, SparkContext, SparkWorkerServer, TaskContext,
} from '../dist/index.js';
import { structuralKey } from '../dist/structural-key.js';

async function start(t, remote, options = {}) {
  const authToken = 'subtract-test-token';
  const worker = remote ? await SparkWorkerServer.start({ authToken, ...options }) : undefined;
  const conf = new SparkConf({ master: remote ? 'remote' : 'local[2]' })
    .set('spark.task.maxFailures', '1');
  if (worker) conf.setExecutors([worker.url], authToken);
  const context = new SparkContext(conf);
  t.after(async () => { await context.stop(); await worker?.close(); });
  return context;
}

test('subtract shuffles a wide left value only once per row', async (t) => {
  const sc = await start(t, true, { maxResponseBytes: 8192 });
  const key = 'x'.repeat(5000);
  const left = sc.parallelize([key, key], 1);
  // Each record fits in its own block, but a [key, key] record is too large.
  assert.equal(await left.subtract(sc.parallelize(['other'], 1)).count(), 2n);
});

test('subtractByKey drops right values and combines duplicate keys before shuffle', async (t) => {
  const sc = await start(t, true, { maxResponseBytes: 8192 });
  // One copy fits beside both small rows. Three copies need separate blocks.
  const key = 'x'.repeat(3000);
  const left = sc.parallelizePairs([['keep', 1], [key, 2], ['keep', 3]], 1);
  const right = sc.parallelizePairs([[key, 'y'.repeat(10000)], [key, 0], [key, 1]], 1);
  const maps = t.mock.method(sc, '_runRemoteShuffleMap');
  assert.deepEqual(await left.subtractByKey(right).collect(), [['keep', 1], ['keep', 3]]);
  const outputs = await Promise.all(maps.mock.calls.map(call => call.result));
  assert.deepEqual(outputs.map(output => output.blockCounts), [[1], [1]]);
});

for (const remote of [false, true]) {
  const mode = remote ? 'remote' : 'local';
  test(`subtract preserves left rows and compares complete values (${mode})`, async (t) => {
    const sc = await start(t, remote);
    const encoded = structuralKey([1]);
    const rows = [0, 3, undefined, NaN, [1], -0, null, encoded, 3, { a: 1, b: 2 }];
    const left = sc.parallelize(rows, 3);
    const right = sc.parallelize([[1], NaN, { b: 2, a: 1 }, null, [1]], 2);
    const expected = [[], [], []];
    for (const row of [0, 3, undefined, -0, encoded, 3]) {
      expected[defaultPartition(row, 3)].push(row);
    }
    assert.deepEqual(await left.subtract(right, 3).collectPartitions(), expected);
    assert.deepEqual(await left.subtract(sc.emptyRDD(), 1).collect(), rows);
    assert.deepEqual(await sc.emptyRDD().subtract(right).collect(), []);
    const pairs = sc.parallelizePairs([[1, 2], [1, 3], [1, 2]], 2);
    assert.deepEqual(await pairs.subtract(sc.parallelizePairs([[1, 3]], 1)).collect(),
      [[1, 2], [1, 2]]);
  });

  test(`subtractByKey preserves partitioning and supports nested plans (${mode})`, async (t) => {
    const sc = await start(t, remote);
    const left = sc.parallelizePairs([
      [{ a: 1, b: 2 }, 'drop'], [2, 'first'], [5, 'other'], [2, 'last'], [0, true],
    ], 2).partitionBy(3);
    const right = sc.parallelizePairs([[{ b: 2, a: 1 }, 4], [-0, 5], [-0, 6]], 1).partitionBy(3);
    const result = left.subtractByKey(right);
    assert.ok(new HashPartitioner(3).equals(result.partitioner));
    assert.deepEqual(await result.collectPartitions(), [[], [], [[2, 'first'], [5, 'other'], [2, 'last']]]);
    assert.deepEqual(await result.lookup(2), ['first', 'last']);
    assert.deepEqual(await result.subtractByKey(right, 1).collect(),
      [[2, 'first'], [5, 'other'], [2, 'last']]);

    const custom = sc.parallelizePairs([[2, false]], 1).partitionBy(3, sc.task(() => 0));
    assert.deepEqual(await result.subtractByKey(custom).collect(), [[5, 'other']]);

    const ids = sc.range(0, 3, 1, 3);
    const observed = ids.map(sc.task(() => TaskContext.get().partitionId));
    assert.deepEqual(await ids.subtract(observed, 2).collect(), []);
  });

  test(`subtractByKey with aligned inputs stops at the first surviving row (${mode})`, async (t) => {
    const sc = await start(t, remote);
    const visited = sc.longAccumulator();
    const visit = sc.task(value => { visited.add(1n); return value; }, { visited });
    const left = sc.parallelizePairs([[0, 1], [2, 2], [4, 3], [1, 4]], 1)
      .partitionBy(2).mapValues(visit);
    const right = sc.parallelizePairs([[0, 5], [1, 6]], 1).partitionBy(2).mapValues(visit);
    assert.deepEqual(await left.subtractByKey(right).take(1), [[2, 2]]);
    // Only key 0 on the right and keys 0 and 2 on the left are needed.
    assert.equal(visited.value(), 3n);
  });
}

test('subtractByKey validates its inputs before scheduling any work', async (t) => {
  const sc = await start(t, false);
  const other = await start(t, false);
  const input = sc.parallelizePairs([[1, 1]], 1);
  assert.throws(() => input.subtractByKey(input, 0), /Partition count/);
  assert.throws(() => input.subtractByKey(other.parallelizePairs([], 1)), /same SparkContext/);
});
