import assert from 'node:assert/strict';
import test from 'node:test';
import { createJoinMatch, probeRows } from 'spark-typescript/execution';

function matcher(options) {
  return createJoinMatch({
    leftWidth: 3, rightWidth: 2, buildRight: true, keepBuild: false,
    combine: (probe, build) => options.buildRight === false
      ? build.concat(probe) : probe.concat(build),
    value: (row, slot) => row[slot],
    ...options,
  });
}

test('join projections agree with the logical row for either build side', () => {
  for (const buildRight of [true, false]) {
    for (const keepBuild of [true, false]) {
      for (const kept of [undefined, [], [0, 1, 2], [3, 4], [4, 1, 1], [2, 0], [1, 4]]) {
        for (const filtered of [true, false]) {
          const left = [10, 20, 30];
          const right = [40, 50];
          const joined = left.concat(right);
          const entry = { row: buildRight ? right : left };
          const probe = buildRight ? left : right;
          const match = matcher({
            buildRight, keepBuild, kept,
            predicateSlots: [1, 3],
            accepts: filtered ? row => row[1] === 20 && row[3] === 40 : undefined,
          });
          assert.deepEqual(match(probe, entry, true), kept?.map(i => joined[i]) ?? joined);
          assert.equal(entry.matched, keepBuild || undefined);
          assert.deepEqual(entry.row, buildRight ? [40, 50] : [10, 20, 30]);
        }
      }
    }
  }
});

test('rejected candidates stay unmatched and preserve the probe for later matches', () => {
  const match = matcher({ kept: [1, 4], keepBuild: true, predicateSlots: [1, 4],
    accepts: row => row[1] === row[4] });
  const entry = { row: [4, 5] };
  const probe = [1, 2, 3];
  assert.equal(match(probe, entry, true), undefined);
  assert.equal(entry.matched, undefined);
  assert.deepEqual(probe, [1, 2, 3]);
  assert.deepEqual(match([1, 5, 3], entry), [5, 5]);
  assert.equal(entry.matched, true);
});

test('only an owned single-match probe is compacted', () => {
  const match = matcher({ kept: [1, 4] });
  const row = [1, 2, 3];
  const entry = { row: [4, 5] };
  assert.notEqual(match(row, entry), row);
  assert.deepEqual(match(Object.freeze([...row]), entry, true), [2, 5]);
  const run = probeRows({ mode: 'pairs', match, unmatchedProbe: () => undefined },
    () => [entry, { row: [4, 6] }], true);
  assert.deepEqual([...run([row])], [[2, 5], [2, 6]]);
  assert.deepEqual(row, [1, 2, 3]);
  assert.equal(match(row, entry, true), row);
  assert.deepEqual(row, [2, 5]);
});

test('custom projections see the complete row after residual filtering', () => {
  const match = matcher({ buildRight: false, kept: [1], predicateSlots: [],
    accepts: row => row[0] === row[3], project: row => [row[4], row[2]] });
  assert.deepEqual(match([1, 5], { row: [1, 2, 3] }), [5, 3]);
  assert.equal(match([2, 5], { row: [1, 2, 3] }), undefined);
});
