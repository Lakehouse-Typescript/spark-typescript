// After npm run build, run node benchmarks/rdd/summaries.mjs [--remote].
// Set BASELINE to a second built dist/index.js to alternate revisions and compare results.
import assert from 'node:assert/strict';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import * as current from '../../dist/index.js';

const remote = process.argv.includes('--remote');
const rows = Number(process.env.ROWS ?? (remote ? 500_000 : 1_000_000));
const runs = Number(process.env.RUNS ?? (remote ? 5 : 9));
assert(Number.isSafeInteger(rows) && rows > 1_300 && Number.isSafeInteger(rows * (rows - 1)));
assert(Number.isSafeInteger(runs) && runs > 0 && runs % 2 === 1);
const revisions = [current];
if (process.env.BASELINE) revisions.unshift(await import(pathToFileURL(resolve(process.env.BASELINE))));

const contexts = [];
const workers = [];
try {
  const workloads = [];
  for (const api of revisions) {
    const conf = new api.SparkConf({ master: remote ? 'remote' : 'local[4]' });
    if (remote) {
      const token = 'spark-summary-loopback-testing-only';
      const worker = await api.SparkWorkerServer.start({ authToken: token });
      workers.push(worker);
      conf.setExecutors([worker.url], token);
    }
    const context = new api.SparkContext(conf);
    contexts.push(context);
    const values = context.range(0, rows, 1, 8);
    const grouped = values.map(context.task(i => i % 64));
    const mapped = values.filter(context.task(i => i % 4 !== 0)).map(context.task(i => i * 0.125));
    const bounds = Array.from({ length: 1025 }, (_, i) => i * rows / 1024);
    workloads.push({
      sum: () => values.sum(),
      stats: async () => {
        const s = await values.stats();
        return [s.count(), s.sum(), s.min(), s.max(), s.mean(), s.variance(), s.sampleVariance()];
      },
      histogram128: () => values.histogram(128),
      fixed1024: () => values.histogram(bounds),
      uneven: () => values.histogram([0, 1, 2, 100, 1300, rows]),
      countApprox: async () => (await values.countApprox(60_000)).getFinalValue(),
      mappedSum: () => mapped.sum(),
      count: () => values.count(),
      grouped: async () => (await grouped.countByValueApprox(60_000)).getFinalValue(),
      rangeTop: () => values.top(25),
      rangeOrdered: () => values.takeOrdered(2_000),
      mappedTop: () => mapped.top(25),
      rangeSample: () => values.takeSample(true, 25, 240),
      indexedPrefix: () => values.zipWithIndex().take(3),
      zippedPrefix: () => values.zip(values).take(3),
    });
  }

  console.log({ node: process.version, remote, rows, runs });
  for (const name of Object.keys(workloads[0])) {
    const samples = workloads.map(() => []);
    let reference;
    for (let run = -2; run < runs; run++) {
      const order = [...workloads.keys()];
      if (run % 2 !== 0) order.reverse();
      for (const index of order) {
        const start = performance.now();
        const result = await workloads[index][name]();
        const elapsed = performance.now() - start;
        if (name === 'stats') {
          // Online summaries and range formulas may differ in the last bits.
          assert.deepEqual(result.slice(0, 5),
            [BigInt(rows), rows * (rows - 1) / 2, 0, rows - 1, (rows - 1) / 2]);
          const population = (rows * rows - 1) / 12;
          const sample = rows * (rows + 1) / 12;
          assert.ok(Math.abs(result[5] - population) <= population * 1e-12);
          assert.ok(Math.abs(result[6] - sample) <= sample * 1e-12);
        } else {
          reference ??= result;
          assert.deepEqual(result, reference);
        }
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
  await Promise.all(workers.map(worker => worker.close()));
}
