import assert from 'node:assert/strict';
import test from 'node:test';
import { HashPartitioner, SparkConf, SparkContext, SparkWorkerServer } from '../dist/index.js';

for (const remote of [false, true]) {
  test(`partitioner metadata follows keys in ${remote ? 'remote' : 'local'} execution`, async (t) => {
    const token = 'partitioner-test-token-0123456789';
    const worker = remote ? await SparkWorkerServer.start({ authToken: token }) : undefined;
    const conf = new SparkConf({ master: remote ? 'remote' : 'local[2]' });
    if (worker) conf.setExecutors([worker.url], token);
    const context = new SparkContext(conf);
    t.after(async () => { await context.stop(); await worker?.close(); });
    const source = context.parallelizePairs([['a', 1], ['b', 2], ['a', 3]], 2);
    assert.equal(source.partitioner, null);
    const partitioned = source.partitionBy(3);
    assert(partitioned.partitioner instanceof HashPartitioner);
    assert(partitioned.partitioner.equals(new HashPartitioner(3)));
    assert.equal(partitioned.partitioner.equals(new HashPartitioner(2)), false);
    assert.equal(partitioned.partitionBy(3), partitioned);
    const preserved = partitioned.filter(context.task(([, value]) => value > 1))
      .mapValues(context.task((value) => value * 2));
    assert.equal(preserved.partitioner, partitioned.partitioner);
    assert.equal(preserved.partitionBy(3), preserved);
    const partitions = await preserved.collectPartitions();
    for (let index = 0; index < partitions.length; index += 1) {
      for (const [key] of partitions[index]) assert.equal(preserved.partitioner.getPartition(key), index);
    }
    assert.equal(partitioned.union(partitioned).partitioner, null);
    assert.equal(partitioned.mapToPair(context.task(([key, value]) => [key, value])).partitioner, null);
    assert(partitioned.reduceByKey(context.task((a, b) => a + b), 3).partitioner instanceof HashPartitioner);
    const custom = context.task((key, count) => key.length % count);
    const customPartitioned = source.partitionBy(2, custom);
    assert.equal(customPartitioned.partitionBy(2, custom), customPartitioned);
    assert.equal(customPartitioned.partitioner.getPartition('abc'), 1);
    assert.notEqual(customPartitioned.partitionBy(2), customPartitioned);
    const objectPartitioner = {
      numPartitions: 2,
      getPartition: context.task((key) => key.length % 2),
      equals(other) { return other === this; },
    };
    const assigned = source.partitionBy(objectPartitioner);
    assert.equal(assigned.partitioner, objectPartitioner);
    assert.equal(assigned.partitionBy(objectPartitioner), assigned);
    const assignedRows = await assigned.collectPartitions();
    for (let index = 0; index < assignedRows.length; index += 1) {
      for (const [key] of assignedRows[index]) assert.equal(objectPartitioner.getPartition(key), index);
    }
    assert.equal(source.partitionBy(new HashPartitioner(3)).partitioner.numPartitions, 3);
    assert.throws(() => new HashPartitioner(0), /positive/);
  });
}

test('combineByKey uses a custom partitioner in both execution modes', async () => {
  const worker = await SparkWorkerServer.start({ authToken: 'custom-partitioner-token' });
  try {
    for (const conf of [
      new SparkConf().setMaster('local[2]'),
      new SparkConf().setMaster('remote').setExecutors([worker.url], 'custom-partitioner-token'),
    ]) {
      const context = new SparkContext(conf);
      try {
        const add = context.task((left, right) => left + right);
        const combine = (partitioner) => context.parallelizePairs(
          [[1, 1], [2, 2], [3, 3], [1, 4], [2, 5], [3, 6]], 3,
        ).combineByKey(context.task((value) => value), add, add, 2, context.task(partitioner))
          .collectPartitions();
        const partitions = await combine((key) => key === 1 ? 1 : 0);
        assert.deepEqual(partitions.map((rows) => rows.sort(([left], [right]) => left - right)),
          [[[2, 7], [3, 9]], [[1, 5]]]);
        await assert.rejects(combine(() => 2), /partition/i);
      } finally {
        await context.stop();
      }
    }
  } finally {
    await worker.close();
  }
});
