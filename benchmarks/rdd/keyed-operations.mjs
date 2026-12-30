// Run after npm run build. Set BASELINE to the previous build's dist/index.js.
import assert from 'node:assert/strict';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

const rows = Number(process.env.ROWS ?? 100_000);
const partitions = Number(process.env.PARTITIONS ?? 1024);
const runs = Number(process.env.RUNS ?? 7);
assert(Number.isSafeInteger(rows) && rows > 0 && rows <= 0x7fffffff);
assert(Number.isSafeInteger(partitions) && partitions > 0);
assert(Number.isSafeInteger(runs) && runs > 0 && runs % 2 === 1);
const builds = [new URL('../../dist/index.js', import.meta.url)];
if (process.env.BASELINE) { builds.unshift(pathToFileURL(resolve(process.env.BASELINE))); }

const contexts = [];
try {
  const jobs = [];
  for (const entry of builds) {
    const { SparkConf, SparkContext } = await import(entry);
    const { SparkSession, rddTableProvider } = await import(new URL('./sql.js', entry));
    const sc = new SparkContext(new SparkConf().setMaster('local[4]'));
    contexts.push(sc);
    const sparse = sc.range(0, rows, 1, partitions).mapToPair(i => [i % 8, i]);
    const dense = sc.range(0, rows, 1, 8).mapToPair(i => [i % 4096, i]);
    const sum = (a, b) => a + b;
    const spark = new SparkSession(sc);
    spark.registerTable('events', rddTableProvider(
      sc.range(0, rows, 1, 8).map(i => [i % 32, i]),
      [{ name: 'bucket', type: 'integer' }, { name: 'amount', type: 'integer' }],
    ));
    const frame = spark.createDataFrame(
      sc.range(0, rows, 1, 4).map(i => [i, (i * 137) % 577]),
      [{ name: 'id', type: 'integer' }, { name: 'score', type: 'integer' }],
    );
    const ids = spark.range(rows);
    jobs.push({
      sparseReduce: () => sparse.reduceByKey(sum, partitions).collectPartitions(),
      sparsePartition: () => sparse.partitionBy(partitions).collectPartitions(),
      denseReduce: () => dense.reduceByKey(sum, 32).collectPartitions(),
      densePartition: () => dense.partitionBy(32).collectPartitions(),
      sort: () => dense.sortByKey(true, 8).collect(),
      frameCount: () => frame.count(),
      frameTop: () => frame.orderBy('score DESC').limit(16).collect(),
      rangeAggregate: () => ids.where('id >= 10').agg('count(*)', 'sum(id)', 'avg(id)').collect(),
      sqlCount: () => spark.sql('SELECT COUNT(*) FROM events').collect(),
      sqlSum: () => spark.sql('SELECT SUM(amount) FROM events').collect(),
      sqlGroup: () => spark.sql(
        'SELECT bucket, COUNT(*), SUM(amount) FROM events GROUP BY bucket ORDER BY bucket',
      ).collect(),
    });
  }

  console.log({ node: process.version, rows, partitions, runs });
  for (const name of Object.keys(jobs[0])) {
    const samples = jobs.map(() => []);
    let reference;
    for (let run = -2; run < runs; run++) {
      const order = [...jobs.keys()];
      if (run % 2 !== 0) { order.reverse(); }
      for (const index of order) {
        globalThis.gc?.();
        const start = performance.now();
        const result = await jobs[index][name]();
        const elapsed = performance.now() - start;
        reference ??= result;
        assert.deepEqual(result, reference);
        if (run >= 0) { samples[index].push(elapsed); }
      }
    }
    const medians = samples.map(times => times.sort((a, b) => a - b)[Math.floor(runs / 2)]);
    console.log(name, { medianMs: medians.at(-1), ...(medians.length === 2 && {
      baselineMs: medians[0], speedup: medians[0] / medians[1],
    }) });
  }
} finally {
  await Promise.all(contexts.map(sc => sc.stop()));
}
