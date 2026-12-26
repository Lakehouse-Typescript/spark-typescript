// After npm run build, run node benchmarks/rdd/subtract.mjs.
// Set BASELINE to another revision's dist/index.js to compare serialized shuffle bytes.
import assert from 'node:assert/strict';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

const leftRows = 4096;
const rightRows = 16384;
const keys = 128;
const expected = Array.from({ length: leftRows }, (_, i) => i).filter(i => i % keys >= keys / 2);

async function measure(revision) {
  const { SparkConf, SparkContext, SparkWorkerServer } = await import(revision);
  const { shuffleBytes } = await import(new URL('./execution/adaptive-shuffle.js', revision));
  const authToken = 'subtract-benchmark';
  const worker = await SparkWorkerServer.start({ authToken, maxConcurrentTasks: 2 });
  const sc = new SparkContext(new SparkConf().setMaster('remote').setExecutors([worker.url], authToken));
  try {
    const left = sc.range(0, leftRows, 1, 4);
    const right = sc.range(0, rightRows, 1, 4);
    const wide = sc.task(i => String(i).padStart(256, '0'));
    const subtract = left.map(sc.task(i => i % keys, { keys })).map(wide)
      .subtract(right.map(sc.task(i => i % (keys / 2), { keys })).map(wide), 4);
    const subtractByKey = left.mapToPair(sc.task(i => [i % keys, i], { keys }))
      .subtractByKey(right.mapToPair(sc.task(i => [i % (keys / 2), 'x'.repeat(256)], { keys })), 4);
    const totals = {};
    for (const [name, job] of Object.entries({ subtract, subtractByKey })) {
      let bytes = 0;
      const record = ({ source }) => {
        for (const input of [source.left, source.right]) {
          // The older cogroup plan references each shuffle directly.
          for (const output of (input.source ?? input).mapOutputs) {
            for (const size of shuffleBytes.get(output)) bytes += size;
          }
        }
      };
      const batches = await Array.fromAsync(sc.iteratePartitionBatches(job, {}, undefined, 4, record));
      const sort = (a, b) => a - b;
      if (job === subtract) {
        assert.deepEqual(batches.flat().map(Number).sort(sort), expected.map(i => i % keys).sort(sort));
      } else {
        assert.deepEqual(batches.flat().map(([, i]) => i).sort(sort), expected);
      }
      totals[name] = bytes;
    }
    return totals;
  } finally {
    await sc.stop();
    await worker.close();
  }
}

const baseline = process.env.BASELINE ? await measure(pathToFileURL(resolve(process.env.BASELINE))) : undefined;
const bytes = await measure(new URL('../../dist/index.js', import.meta.url));
console.log({ node: process.version, leftRows, rightRows, outputRows: expected.length, baseline, bytes });
