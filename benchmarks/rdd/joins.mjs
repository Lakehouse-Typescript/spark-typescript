// After npm run build, run node --expose-gc benchmarks/rdd/joins.mjs.
// Set BASELINE to another revision's dist/index.js to alternate between builds.
import assert from 'node:assert/strict';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import * as current from '../../dist/index.js';

const rows = Number(process.env.ROWS ?? 1_000);
const keys = Number(process.env.KEYS ?? 30_000);
const runs = Number(process.env.RUNS ?? 7);
assert(Number.isSafeInteger(rows) && rows > 0);
assert(Number.isSafeInteger(keys) && keys > 0);
assert(Number.isSafeInteger(runs) && runs > 0 && runs % 2 === 1);
const revisions = [current];
if (process.env.BASELINE) revisions.unshift(await import(pathToFileURL(resolve(process.env.BASELINE))));

const contexts = revisions.map(api => new api.SparkContext(new api.SparkConf({ master: 'local[4]' })));
try {
  const jobs = contexts.map(context => {
    const hot = context.range(0, rows, 1, 4).mapToPair(i => ['hot', i]);
    const unique = context.range(0, keys, 1, 4).mapToPair(i => [i, i]);
    const inner = hot.join(hot, 1);
    const outer = hot.fullOuterJoin(hot, 1);
    const oneToOne = unique.join(unique, 4);
    const ids = context.range(0, rows, 1, 4);
    const product = ids.cartesian(ids);
    const filtered = ids.filter(i => i % 2 === 0).cartesian(ids.filter(i => i % 3 === 0));
    const wide = ids.cartesian(context.range(0, keys, 1, 1));
    return {
      cartesianTake: () => wide.take(1),
      cartesianCount: () => product.count(),
      filteredCartesianCount: () => filtered.count(),
      innerTake: () => inner.take(1),
      fullOuterTake: () => outer.take(1),
      innerCount: () => inner.count(),
      fullOuterCount: () => outer.count(),
      oneToOneCount: () => oneToOne.count(),
    };
  });
  const first = { _tag: 'Some', value: 0 };
  const pairs = BigInt(rows) ** 2n;
  const expected = {
    cartesianTake: [[0, 0]],
    cartesianCount: pairs,
    filteredCartesianCount: BigInt(Math.ceil(rows / 2)) * BigInt(Math.ceil(rows / 3)),
    innerTake: [['hot', [0, 0]]],
    fullOuterTake: [['hot', [first, first]]],
    innerCount: pairs,
    fullOuterCount: pairs,
    oneToOneCount: BigInt(keys),
  };
  console.log({ node: process.version, rows, keys, runs });
  for (const name of Object.keys(expected)) {
    const samples = jobs.map(() => []);
    for (let run = -2; run < runs; run++) {
      const order = [...jobs.keys()];
      if (run % 2 !== 0) order.reverse();
      for (const index of order) {
        globalThis.gc?.();
        const start = performance.now();
        const result = await jobs[index][name]();
        const elapsed = performance.now() - start;
        assert.deepEqual(result, expected[name]);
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
