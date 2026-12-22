import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { performance } from 'node:perf_hooks';
import { SparkConf, SparkContext } from '../../dist/index.js';

const directory = process.argv[2] === undefined ? await mkdtemp(join(tmpdir(), 'spark-word-count-')) : undefined;
const input = directory === undefined ? resolve(process.argv[2]) : join(directory, 'words.txt');
const context = new SparkContext(new SparkConf().setMaster('local[4]'));

try {
  if (directory !== undefined) await writeFile(input, 'one two three four five six\n'.repeat(60_000));
  for (let run = 1; run <= 3; run += 1) {
    const start = performance.now();
    const counts = await context.textFile(input, 4)
      .flatMap((line) => line.split(/\s+/).filter(Boolean))
      .mapToPair((word) => [word, 1])
      .reduceByKey((left, right) => left + right, 4)
      .collect();
    const words = counts.reduce((total, [, count]) => total + count, 0);
    console.log(`Run ${run} · ${Math.round(performance.now() - start)} ms · ${words} words`);
  }
} finally {
  await context.stop();
  if (directory !== undefined) await rm(directory, { recursive: true, force: true });
}
