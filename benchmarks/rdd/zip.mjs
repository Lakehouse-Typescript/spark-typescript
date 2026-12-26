// Run after npm run build. Set BASELINE to another revision's built dist/index.js.
import assert from 'node:assert/strict';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import * as current from '../../dist/index.js';

const rows = Number(process.env.ROWS ?? 500_000);
const runs = Number(process.env.RUNS ?? 7);
assert(Number.isSafeInteger(rows) && rows > 0 && Number.isSafeInteger(rows * rows));
assert(Number.isSafeInteger(runs) && runs > 0 && runs % 2 === 1);
const revisions = [current];
if (process.env.BASELINE) revisions.unshift(await import(pathToFileURL(resolve(process.env.BASELINE))));

const contexts = [];
try {
  const workloads = revisions.map(({ SparkConf, SparkContext }) => {
    const context = new SparkContext(new SparkConf({ master: 'local[4]' }));
    contexts.push(context);
    const left = context.range(0, rows, 1, 8);
    const right = context.range(1, rows + 1, 1, 8);
    const pairs = left.zip(right);
    const add = ([a, b]) => a + b;
    return {
      count: () => pairs.count(),
      mapSum: () => pairs.map(add).sum(),
      nested: () => pairs.zip(left).map(([[a, b], c]) => a === c ? a + b : NaN).sum(),
      asyncLeft: () => left.map(async i => i).zip(right).map(add).sum(),
    };
  });

  console.log({ node: process.version, rows, runs });
  for (const name of Object.keys(workloads[0])) {
    const samples = workloads.map(() => []);
    for (let run = -2; run < runs; run++) {
      const order = [...workloads.keys()];
      if (run % 2 !== 0) order.reverse();
      for (const index of order) {
        const start = performance.now();
        const result = await workloads[index][name]();
        const elapsed = performance.now() - start;
        assert.equal(result, name === 'count' ? BigInt(rows) : rows * rows);
        if (run >= 0) samples[index].push(elapsed);
      }
    }
    const medians = samples.map(times => times.sort((a, b) => a - b)[Math.floor(runs / 2)]);
    console.log(name, { medianMs: medians.at(-1), ...(medians.length === 2 && {
      baselineMs: medians[0], speedup: medians[0] / medians[1],
    }) });
  }
} finally {
  await Promise.all(contexts.map(context => context.stop()));
}
