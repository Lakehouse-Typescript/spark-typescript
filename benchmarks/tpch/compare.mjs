import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { parseArgs } from 'node:util';

const { values, positionals } = parseArgs({
  allowPositionals: true,
  options: {
    'per-query': { type: 'boolean', default: false },
    'typescript-repeat': { type: 'string', multiple: true, default: [] },
    'spark-repeat': { type: 'string', multiple: true, default: [] },
  },
});
assert.equal(positionals.length, 2, 'Provide TypeScript and Spark reports');
const names = Array.from({ length: 22 }, (_, index) => `q${String(index + 1).padStart(2, '0')}`);
const tables = [
  'customer', 'lineitem', 'nation', 'orders', 'part', 'partsupp', 'region', 'supplier',
];
function timings(report) {
  assert(Number.isSafeInteger(report.repeat) && report.repeat > 0, 'Invalid repeat count');
  assert.deepEqual(Object.keys(report.snapshots).sort(), tables, 'Full table snapshots');
  for (const fingerprint of Object.values(report.snapshots)) {
    assert.match(fingerprint, /^[a-f0-9]{64}$/, 'Snapshot fingerprint');
  }
  assert.deepEqual(report.queries.map(({ name }) => name).sort(), names, 'Full query suite');
  return new Map(report.queries.map((query) => {
    const { name, samplesMs, error } = query;
    assert.equal(error, undefined, `${report.engine} ${name} failed`);
    assert.equal(samplesMs.length, report.repeat, `${report.engine} ${name} samples`);
    assert(samplesMs.every((sample) => Number.isFinite(sample) && sample > 0),
      `${report.engine} ${name} timings`);
    assert.match(query.inputHash, /^[a-f0-9]{64}$/, `${name} input hash`);
    const sorted = [...samplesMs].sort((a, b) => a - b);
    const median = (sorted[Math.floor((sorted.length - 1) / 2)]
      + sorted[Math.floor(sorted.length / 2)]) / 2;
    return [name, { median, inputHash: query.inputHash }];
  }));
}
async function combine(paths, engine) {
  const reports = await Promise.all(paths.map(async (path) =>
    JSON.parse(await readFile(path, 'utf8'))));
  const [first] = reports;
  for (const report of reports) {
    assert.equal(report.engine, engine);
    for (const key of ['version', 'scale', 'warmup', 'repeat', 'snapshots', 'settings']) {
      assert.deepEqual(report[key], first[key], `${engine} ${key}`);
    }
    timings(report);
  }
  const queries = names.map((name) => {
    const parts = reports.map((report) => report.queries.find((query) => query.name === name));
    for (const part of parts) assert.equal(part.inputHash, parts[0].inputHash, `${name} inputs`);
    return { name, inputHash: parts[0].inputHash,
      samplesMs: parts.flatMap((part) => part.samplesMs) };
  });
  return { ...first, repeat: first.repeat * reports.length, queries };
}
assert.equal(values['typescript-repeat'].length, values['spark-repeat'].length,
  'Provide the same number of independent runs for both engines');
const [typescript, spark] = await Promise.all([
  combine([positionals[0], ...values['typescript-repeat']], 'spark-typescript'),
  combine([positionals[1], ...values['spark-repeat']], 'spark'),
]);
for (const key of ['scale', 'warmup', 'repeat', 'snapshots']) {
  assert.deepEqual(typescript[key], spark[key], key);
}
const left = timings(typescript);
const right = timings(spark);
let typescriptTotal = 0;
let sparkTotal = 0;
let faster = 0;
console.log('Query   TypeScript (s)   Spark (s)   TS / Spark');
for (const name of names) {
  const a = left.get(name);
  const b = right.get(name);
  assert.equal(a.inputHash, b.inputHash, `${name} inputs`);
  typescriptTotal += a.median;
  sparkTotal += b.median;
  if (a.median < b.median) faster += 1;
  console.log(`${name.toUpperCase()} `
    + `${(a.median / 1000).toFixed(3).padStart(16)} `
    + `${(b.median / 1000).toFixed(3).padStart(11)} `
    + `${(a.median / b.median).toFixed(2).padStart(11)}x`);
}
console.log(`SF${typescript.scale}: ${(typescriptTotal / 1000).toFixed(3)}s vs `
  + `${(sparkTotal / 1000).toFixed(3)}s, `
  + `${(typescriptTotal / sparkTotal).toFixed(2)}x, ${faster}/22 faster`);
if (typescriptTotal >= sparkTotal || (values['per-query'] && faster !== names.length)) {
  process.exitCode = 1;
}
