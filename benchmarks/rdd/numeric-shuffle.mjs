// After npm run build, run node benchmarks/rdd/numeric-shuffle.mjs.
// Set BASELINE to another revision's dist/index.js to compare both in one process.
import assert from 'node:assert/strict';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import * as current from '../../dist/index.js';

const rows = Number(process.env.ROWS ?? 200_000);
const runs = Number(process.env.RUNS ?? 7);
assert(Number.isSafeInteger(rows) && rows > 0);
assert(Number.isSafeInteger(runs) && runs > 0 && runs % 2 === 1);
const revisions = [current];
if (process.env.BASELINE) revisions.unshift(await import(pathToFileURL(resolve(process.env.BASELINE))));

const contexts = revisions.map(api => new api.SparkContext(new api.SparkConf({ master: 'local[4]' })));
const partitions = 31;
const timestamp = 1_750_000_000_000;
try {
  const jobs = contexts.map(context => {
    const values = context.range(0, rows, 1, 8);
    const integers = values.mapToPair(i => [i, i]).partitionBy(partitions);
    const times = values.mapToPair(i => [timestamp + i, i]).partitionBy(partitions);
    const fractions = values.mapToPair(i => [(i % 32_768) + 0.25, 1])
      .reduceByKey((a, b) => a + b, partitions);
    return {
      int32PartitionBy: () => integers.count(),
      timestampPartitionBy: () => times.count(),
      fractionalReduceByKey: () => fractions.collect(),
    };
  });

  console.log({ node: process.version, rows, runs, partitions });
  for (const [name, key] of [
    ['int32Hash', i => i],
    ['timestampHash', i => timestamp + i],
    ['fractionalHash', i => i + 0.25],
    ['bigintHash', i => BigInt(timestamp + i)],
  ]) {
    const keys = Array.from({ length: rows }, (_, i) => key(i));
    await measure(name, revisions.map(({ defaultPartition }) => () => {
      const targets = new Uint8Array(rows);
      for (let i = 0; i < rows; i++) targets[i] = defaultPartition(keys[i], partitions);
      return targets;
    }));
  }
  for (const name of Object.keys(jobs[0])) await measure(name, jobs.map(job => job[name]));
} finally {
  await Promise.all(contexts.map(context => context.stop()));
}

async function measure(name, actions) {
  const samples = actions.map(() => []);
  let reference;
  for (let run = -2; run < runs; run++) {
    const order = [...actions.keys()];
    if (run % 2 !== 0) order.reverse();
    for (const index of order) {
      const start = performance.now();
      const result = await actions[index]();
      const elapsed = performance.now() - start;
      reference ??= result;
      assert.deepEqual(result, reference);
      if (run >= 0) samples[index].push(elapsed);
    }
  }
  const medians = samples.map(times => times.sort((a, b) => a - b)[Math.floor(runs / 2)]);
  console.log(name, { medianMs: medians.at(-1), ...(medians.length === 2 && {
    baselineMs: medians[0], speedup: medians[0] / medians[1],
  }) });
}
