import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { test } from 'node:test';

const execute = promisify(execFile);
const compare = new URL('../benchmarks/tpch/compare.mjs', import.meta.url);

test('TPC-H comparison requires matching, successful full-suite reports', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-tpch-compare-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const names = Array.from({ length: 22 }, (_, index) =>
    `q${String(index + 1).padStart(2, '0')}`);
  const tables = ['customer', 'lineitem', 'nation', 'orders',
    'part', 'partsupp', 'region', 'supplier'];
  const report = (engine, time) => ({
    engine, scale: 1, warmup: 1, repeat: 3,
    snapshots: Object.fromEntries(tables.map((name) => [name, 'b'.repeat(64)])),
    queries: names.map((name) => ({
      name, inputHash: 'a'.repeat(64), samplesMs: [time, time, time],
    })),
  });
  const typescript = report('spark-typescript', 1);
  const spark = report('spark', 2);
  const left = join(directory, 'typescript.json');
  const right = join(directory, 'spark.json');
  const save = async () => {
    await writeFile(left, JSON.stringify(typescript));
    await writeFile(right, JSON.stringify(spark));
  };
  const run = () => execute(process.execPath, [
    fileURLToPath(compare), '--per-query', left, right,
  ]);
  await save();
  assert.match((await run()).stdout, /22\/22 faster/);
  const combined = () => execute(process.execPath, [
    fileURLToPath(compare), '--typescript-repeat', left, '--spark-repeat', right, left, right,
  ]);
  assert.match((await combined()).stdout, /22\/22 faster/);
  await assert.rejects(execute(process.execPath, [
    fileURLToPath(compare), '--typescript-repeat', left, left, right,
  ]), /same number/);
  spark.snapshots.lineitem = 'invalid';
  await save();
  await assert.rejects(run(), /Snapshot fingerprint/);
  spark.snapshots.lineitem = 'b'.repeat(64);
  spark.queries[0].inputHash = 'b'.repeat(64);
  await save();
  await assert.rejects(run(), /inputs/);
  spark.queries[0].inputHash = 'a'.repeat(64);
  spark.queries[0].error = 'query failed';
  await save();
  await assert.rejects(run(), /failed/);
  delete spark.queries[0].error;
  spark.queries.pop();
  await save();
  await assert.rejects(run(), /Full query suite/);
});
