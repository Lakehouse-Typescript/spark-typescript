import assert from 'node:assert/strict';
import {mkdtempSync, readdirSync, rmSync, statSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {executeSpilledJoin} from 'spark-typescript/execution/spill';

const rows = Number(process.env.ROWS ?? 100000);
const distinct = Number(process.env.DISTINCT ?? rows);
assert.ok(Number.isSafeInteger(rows) && rows > 0);
assert.ok(Number.isSafeInteger(distinct) && distinct > 0 && distinct <= rows);
const dir = mkdtempSync(join(tmpdir(), 'join-storage-'));
const previous = process.env.TMPDIR;
const key = row => row[0] + '/' + row[1] + '/' + row[2] + '/' + row[3].coefficient;
const policy = {
  limit: () => 4 * 1024 ** 3,
  workingMemory: () => undefined,
  exceeded: name => new RangeError(name),
  error: (_, message) => new Error(message),
};
function row(i) {
  return [BigInt(i), BigInt(i % 100000), ['DE', 'US', 'JP', 'VN'][i % 4],
    {kind: 'decimal', coefficient: BigInt(i) * 125n, scale: 2}];
}
async function run(countBuildKeys) {
  const start = performance.now();
  let buildMs, bytes, count = 0;
  const stream = executeSpilledJoin({
    policy, mode: 'pairs', keepBuild: false, keepProbe: false, countBuildKeys,
    buildKey: key, probeKey: key, match: probe => probe,
    unmatchedBuild: assert.fail, unmatchedProbe: assert.fail,
    async *build() {
      for (let i = 0; i < rows; i++) yield row(i % distinct);
    },
    async *probe() {
      buildMs = performance.now() - start;
      const dirs = readdirSync(dir);
      assert.equal(dirs.length, 1);
      bytes = statSync(join(dir, dirs[0], 'spill.db')).size;
      for (let i = 0; i < distinct; i++) yield row(i);
    },
  });
  let expected = 0, repetitions = 0;
  for await (const [id] of stream) {
    assert.equal(id, BigInt(expected));
    count++;
    if (++repetitions === Math.floor((rows - 1 - expected) / distinct) + 1) {
      expected++;
      repetitions = 0;
    }
  }
  assert.equal(count, rows);
  assert.equal(expected, distinct);
  assert.deepEqual(readdirSync(dir), []);
  console.log(JSON.stringify({rows, distinct, countBuildKeys, bytes, buildMs,
    probeMs: performance.now() - start - buildMs}));
}
try {
  process.env.TMPDIR = dir;
  for (const mode of [false, true, true, false]) await run(mode);
} finally {
  if (previous === undefined) delete process.env.TMPDIR;
  else process.env.TMPDIR = previous;
  rmSync(dir, {recursive: true, force: true});
}
