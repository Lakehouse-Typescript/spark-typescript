// After npm run build, run node benchmarks/rdd/lookup.mjs.
// Set BASELINE to another revision's dist/index.js for an interleaved comparison.
import assert from 'node:assert/strict';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import * as current from '../../dist/index.js';

const revisions = [current];
if (process.env.BASELINE) revisions.unshift(await import(pathToFileURL(resolve(process.env.BASELINE))));
const contexts = revisions.map(api => new api.SparkContext(new api.SparkConf({ master: 'local[4]' })));
const partitions = 64;
const keys = 1024;
const matches = 64;
const rows = keys * matches;
const runs = 31;
try {
  const jobs = [];
  for (const context of contexts) {
    const pairs = context.range(0, rows, 1, 8).mapToPair(i => [i % keys, i])
      .partitionBy(partitions).cache();
    assert.equal(await pairs.count(), BigInt(rows));
    jobs.push(pairs);
  }
  const samples = jobs.map(() => []);
  for (let run = -5; run < runs; run++) {
    const key = ((run + 6) * 47) % keys;
    const expected = Array.from({ length: matches }, (_, i) => key + i * keys);
    const order = [...jobs.keys()];
    if (run % 2 !== 0) order.reverse();
    for (const index of order) {
      const start = performance.now();
      const values = await jobs[index].lookup(key);
      const elapsed = performance.now() - start;
      assert.deepEqual(values, expected);
      if (run >= 0) samples[index].push(elapsed);
    }
  }
  const medians = samples.map(times => times.sort((a, b) => a - b)[Math.floor(runs / 2)]);
  console.log({ node: process.version, rows, partitions, runs, medianMs: medians.at(-1),
    ...(medians.length === 2 && { baselineMs: medians[0], speedup: medians[0] / medians[1] }) });
} finally {
  await Promise.all(contexts.map(context => context.stop()));
}
