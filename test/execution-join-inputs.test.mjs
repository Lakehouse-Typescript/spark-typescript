import assert from 'node:assert/strict';
import test from 'node:test';
import { planJoinInputs, planJoinStorage, preferRightBuild } from '../dist/execution/index.js';

test('outer joins favor the unpreserved build side up to the cost boundary', () => {
  for (const preserve of [true, false]) {
    assert.equal(preferRightBuild(5, 5, preserve, preserve), true);
    assert.equal(preferRightBuild(4, 5, preserve, preserve), false);
  }
  assert.equal(preferRightBuild(5, 20, true, false), true);
  assert.equal(preferRightBuild(5, 21, true, false), false);
  assert.equal(preferRightBuild(20, 5, false, true), false);
  assert.equal(preferRightBuild(21, 5, false, true), true);
});

test('runtime filters reorient the full join without changing output order', () => {
  const left = {
    relation: 'L', keys: [1], expressions: ['a'], filters: [],
    preserve: false, needsPayload: false,
  };
  const right = {
    relation: 'R', keys: [2], expressions: ['b'], filters: [],
    preserve: false, needsPayload: true,
  };
  const estimate = (_, filters) => filters[0] ?? 100;
  const initial = planJoinInputs(left, right, false, () => assert.fail());
  assert.equal(initial.build, 'L');
  assert.equal(initial.countBuildKeys, true);
  assert.deepEqual(initial.combine(['R'], ['L']), ['L', 'R']);
  right.filters.push(3);
  const filtered = planJoinInputs(left, right, false, estimate);
  assert.equal(filtered.build, 'R');
  assert.equal(filtered.probe, 'L');
  assert.equal(filtered.buildKeys, right.keys);
  assert.equal(filtered.probeKeys, left.keys);
  assert.equal(filtered.buildKeyExpressions, right.expressions);
  assert.equal(filtered.probeKeyExpressions, left.expressions);
  assert.equal(filtered.buildFilters, right.filters);
  assert.equal(filtered.probeFilters, left.filters);
  assert.equal(filtered.countBuildKeys, false);
  assert.deepEqual(filtered.combine(['L'], ['R']), ['L', 'R']);
  left.filters.push(3);
  assert.equal(planJoinInputs(left, right, false, estimate).buildRight, true);
  left.preserve = true;
  const preserved = planJoinInputs(left, right, false);
  assert.equal(preserved.keepBuild, true);
  assert.equal(preserved.keepProbe, false);
  assert.equal(preserved.countBuildKeys, false);
});

test('plans join storage using the available budget and spill policy', () => {
  const input = {
    hashJoin: true, spillLimit: 1000, automatic: true, spillAvailable: true,
    availableBytes: 100, buildBytes: 101,
  };
  assert.equal(planJoinStorage(input), 'spill');
  assert.equal(planJoinStorage({ ...input, buildBytes: 100 }), 'adaptive');
  assert.equal(planJoinStorage({ ...input, buildBytes: undefined }), 'adaptive');
  assert.equal(planJoinStorage({ ...input, spillAvailable: false }), 'adaptive');
  assert.equal(planJoinStorage({ ...input, automatic: false }), 'spill');
  assert.equal(planJoinStorage({ ...input, spillLimit: undefined }), 'memory');
  assert.equal(planJoinStorage({ ...input, hashJoin: false }), 'memory');
});
