// After npm run build, run node --expose-gc benchmarks/rdd/intersection.mjs.
// Set BASELINE to another revision's dist/index.js for an interleaved comparison.
// Set REMOTE=1 to run on two loopback workers and report serialized shuffle bytes.
import assert from 'node:assert/strict';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

const remote = process.env.REMOTE === '1';
const revisions = [new URL('../../dist/index.js', import.meta.url)];
if (process.env.BASELINE) revisions.unshift(pathToFileURL(resolve(process.env.BASELINE)));
const contexts = [];
const workers = [];
const runs = 7;

async function measureShuffle(job, revision, expected) {
  const { shuffleBytes } = await import(new URL('./execution/adaptive-shuffle.js', revision));
  let bytes = 0;
  const measure = ({ source }) => {
    for (const side of [source.left, source.right]) {
      // The old cogroup plan references both shuffles directly.
      const shuffle = side.source ?? side;
      for (const output of shuffle.mapOutputs) {
        for (const size of shuffleBytes.get(output)) bytes += size;
      }
    }
  };
  const parts = await Array.fromAsync(job.context.iteratePartitionBatches(job, {}, undefined, 4, measure));
  assert.deepEqual(parts.flat().sort((a, b) => a - b), expected);
  return bytes;
}

try {
  for (const revision of revisions) {
    const { SparkConf, SparkContext, SparkWorkerServer } = await import(revision);
    const conf = new SparkConf({ master: remote ? 'remote' : 'local[4]' });
    if (remote) {
      const authToken = 'intersection-benchmark';
      const endpoints = [];
      for (let i = 0; i < 2; i++) {
        const worker = await SparkWorkerServer.start({ authToken, maxConcurrentTasks: 2 });
        workers.push(worker);
        endpoints.push(worker.url);
      }
      conf.setExecutors(endpoints, authToken);
    }
    contexts.push(new SparkContext(conf));
  }
  for (const [name, rows, keys] of [
    ['duplicates', 500_000, 64],
    ['unique', 50_000, 50_000],
  ]) {
    const jobs = contexts.map(context => {
      const input = context.range(0, rows, 1, 8);
      const left = input.map(context.task(i => i % keys, { keys }));
      const right = input.map(context.task(i => i % keys + keys / 2, { keys }));
      return left.intersection(right, 4);
    });
    const expected = Array.from({ length: keys / 2 }, (_, i) => i + keys / 2);
    const samples = jobs.map(() => []);
    for (let run = -2; run < runs; run++) {
      const order = [...jobs.keys()];
      if (run % 2 !== 0) order.reverse();
      for (const index of order) {
        globalThis.gc?.();
        const start = performance.now();
        const values = await jobs[index].collect();
        const elapsed = performance.now() - start;
        assert.deepEqual(values.sort((a, b) => a - b), expected);
        if (run >= 0) samples[index].push(elapsed);
      }
    }
    const medians = samples.map(times => times.sort((a, b) => a - b)[Math.floor(runs / 2)]);
    const bytes = [];
    if (remote) {
      for (const [i, job] of jobs.entries()) bytes.push(await measureShuffle(job, revisions[i], expected));
    }
    console.log(name, { node: process.version, rowsPerSide: rows, keysPerSide: keys, runs,
      medianMs: medians.at(-1), ...(remote && { shuffleBytes: bytes.at(-1) }),
      ...(medians.length === 2 && {
        baselineMs: medians[0], ...(remote && { baselineBytes: bytes[0] }),
        speedup: medians[0] / medians[1],
      }) });
  }
} finally {
  await Promise.all(contexts.map(context => context.stop()));
  await Promise.all(workers.map(worker => worker.close()));
}
