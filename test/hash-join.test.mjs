import assert from 'node:assert/strict';
import test from 'node:test';
import { probeRows, WorkingMemory } from 'spark-typescript/execution';
import { buildJoinIndex, executeSpilledJoin } from 'spark-typescript/execution/spill';

async function* stream(rows) { yield* rows; }

function fixture() {
  const budget = new WorkingMemory(16384, {
    valueBytes: () => 8, rowBytes: () => 128,
    exceeded: () => new RangeError('memory limit'),
  });
  const policy = {
    workingMemory: () => budget,
    limit: () => 1024 * 1024,
    error: (_, message) => new Error(message),
    exceeded: name => new RangeError(name),
  };
  return { budget, policy };
}

const key = row => row[0];
const build = [[1, 'a'], [null, 'b'], [1, 'c'], [2, 'd'], [1, 'e']];
const probe = [[1], [null], [3], [2], [1]];

for (const mode of ['pairs', 'semi', 'anti']) {
  test(mode + ' joins preserve probe order through automatic and forced spill', async () => {
    const { budget, policy } = fixture();
    const keepBuild = mode === 'pairs';
    const expected = mode === 'pairs'
      ? [[1, 'a'], [1, 'e'], [null, null], [3, null], [2, 'd'], [1, 'a'], [1, 'e'],
         [null, 'b'], [null, 'c']]
      : mode === 'semi' ? [[1], [2], [1]] : [[null], [3]];
    for (const path of ['memory', 'automatic', 'forced']) {
      let scans = 0;
      let comparisons = 0;
      const options = {
        policy, mode, keepBuild, keepProbe: true,
        build() { scans++; return stream(build); },
        probe: () => stream(probe),
        buildKey: key, probeKey: key,
        comparison() { comparisons++; },
        match(row, entry) {
          if (entry.row[1] === 'c') return;
          entry.matched = true;
          return mode === 'pairs' ? [row[0], entry.row[1]] : row;
        },
        project: row => row,
        unmatchedProbe: row => [row[0], null],
        unmatchedBuild: row => [null, row[1]],
      };
      const memory = budget.reserve('join');
      if (path === 'automatic') memory.adjust(16384 - 500);
      try {
        const prepared = path === 'forced' ? undefined : await buildJoinIndex({
          rows: options.build, key, keepBuild, memory, policy, denseKeys: true,
          keyBytes: () => 8,
          canSpill: error => error.message === 'memory limit',
        });
        let actual;
        if (path === 'memory') {
          assert.equal(prepared.kind, 'memory');
          const visit = probeRows(options, row => prepared.index.get(key(row)), false);
          actual = [...visit(probe)];
          for (const entry of prepared.all) {
            if (!entry.matched) actual.push(options.unmatchedBuild(entry.row));
          }
        } else {
          if (prepared) assert.equal(prepared.kind, 'spill');
          actual = await Array.fromAsync(executeSpilledJoin(options, undefined, prepared));
        }
        assert.deepEqual(actual, expected, path);
        assert.equal(scans, 1);
        assert.equal(comparisons, mode === 'pairs' ? 7 : 3);
      } finally {
        memory.release();
      }
      assert.equal(budget.availableBytes, 16384);
    }
  });
}

test('a failed build after migration closes the store and returns the cache budget', async () => {
  const { budget, policy } = fixture();
  const memory = budget.reserve('join');
  await assert.rejects(buildJoinIndex({
    async *rows() { yield* build; throw new Error('source stopped'); },
    key, keepBuild: true, memory, policy, keyBytes: () => 5500, canSpill: () => true,
  }), /source stopped/);
  assert.equal(budget.availableBytes, 16384);
});

test('dense payload joins preserve duplicates, sparse tails and key identity', async () => {
  const { budget, policy } = fixture();
  const rows = [-2, -1, -0, 1, 1, 1000000000, 2, 2n, '2', -2, null]
    .map((k, i) => [k, i]);
  const run = async denseKeys => {
    const memory = budget.reserve('join');
    try {
      const result = await buildJoinIndex({
        rows: () => stream(rows), key, keepBuild: true, denseKeys,
        memory, policy, keyBytes: () => 8, canSpill: () => false,
      });
      assert.equal(result.kind, 'memory');
      const { index, all } = result;
      return [index.size, [...index], [...index.keys()], [...index.values()], all,
        rows.map(([k]) => index.get(k)), index.get(3)];
    } finally {
      memory.release();
    }
  };
  assert.deepEqual(await run(true), await run(false));
});

test('consecutive payload keys fit the same budget without spilling', async () => {
  const { budget, policy } = fixture();
  const rows = Array.from({ length: 90 }, (_, i) => [i, i * 2]);
  for (const denseKeys of [false, true]) {
    const memory = budget.reserve('join');
    try {
      const result = await buildJoinIndex({
        rows: () => stream(rows), key, keepBuild: false, denseKeys,
        memory, policy, keyBytes: () => 8, canSpill: () => true,
      });
      if (result.kind === 'spill') result.spill.close();
      assert.equal(result.kind, denseKeys ? 'memory' : 'spill');
      if (denseKeys) assert.deepEqual(result.index.get(89).row, [89, 178]);
    } finally {
      memory.release();
    }
  }
});
