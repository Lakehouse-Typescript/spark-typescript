import assert from 'node:assert/strict';
import test from 'node:test';
import { univariateKernel, bivariateKernel } from '../dist/execution/index.js';

test('parallel moments match a single pass across uneven partitions', () => {
  const rows = [[3, 7], [8, -1], [2, 3], [0, 0], [14, 6]];
  for (const name of ['var_pop', 'var_samp', 'stddev_pop', 'stddev_samp', 'kurtosis', 'skewness',
    'covar_pop', 'covar_samp', 'corr', 'regr_avgx', 'regr_avgy', 'regr_slope', 'regr_intercept',
    'regr_r2', 'regr_sxx', 'regr_syy', 'regr_sxy']) {
    const kernel = /^(var_|stddev_|kurtosis|skewness)/.test(name)
      ? univariateKernel(name) : bivariateKernel(name, () => assert.fail(name));
    function accumulate(partition) {
      const state = kernel.create();
      for (const row of partition) kernel.add(state, ...row);
      return state;
    }
    const expected = kernel.finish(accumulate(rows));
    assert.equal(kernel.finish(accumulate([])), null);
    for (let split = 0; split <= rows.length; split++) {
      const merged = kernel.merge(accumulate(rows.slice(0, split)), accumulate(rows.slice(split)));
      assert.ok(Math.abs(kernel.finish(merged) - expected) < 1e-12, name);
    }
  }
});

test('correlation preserves finite results across extreme scales', () => {
  const kernel = bivariateKernel('corr', () => null);
  for (const scale of [1e100, 1e-100]) {
    const state = kernel.create();
    for (const x of [-scale, 0, scale]) kernel.add(state, -x, x);
    const result = kernel.finish(state);
    assert.ok(result !== null && Math.abs(result + 1) < 1e-14);
  }
});

test('adjacent doubles keep their variance across row order and partition boundaries', () => {
  const base = 1e16;
  const cases = [
    ['corr', 1], ['regr_slope', 1], ['regr_intercept', 0], ['regr_r2', 1],
    ['regr_sxx', 8], ['regr_syy', 8], ['regr_sxy', 8], ['covar_samp', 4],
    ['regr_avgx', base + 2], ['regr_avgy', base + 2], ['var_samp', 4],
  ];
  for (const [name, expected] of cases) {
    const kernel = name === 'var_samp' ? univariateKernel(name) : bivariateKernel(name, () => assert.fail(name));
    function partial(rows) {
      const state = kernel.create();
      for (const x of rows) kernel.add(state, x, x);
      return state;
    }
    for (const rows of [[base, base + 2, base + 4], [base + 4, base + 2, base]]) {
      for (let i = 0; i <= rows.length; i++) {
        const result = kernel.finish(kernel.merge(partial(rows.slice(0, i)), partial(rows.slice(i))));
        assert.ok(result !== null && Math.abs(result - expected) < 1e-12, name);
      }
    }
  }
  const kernel = bivariateKernel('corr', () => assert.fail('false zero variance'));
  const state = kernel.create();
  kernel.add(state, base, base + 2);
  kernel.add(state, base + 2, base);
  assert.equal(kernel.finish(state), -1);
});

test('correlation rescales each column before squaring and aligns independent partitions', () => {
  for (const name of ['corr', 'regr_r2']) {
    const kernel = bivariateKernel(name, () => assert.fail('nonconstant column'));
    for (const [x, y] of [[1e155, 1e155], [1e-170, 1e-170], [1e300, 1e-300], [1e-300, 1e300]]) {
      const all = kernel.create(), left = kernel.create(), right = kernel.create();
      for (const v of [0, 1, 2, 4]) {
        kernel.add(all, -v * y, v * x);
        kernel.add(v < 2 ? left : right, -v * y, v * x);
      }
      const expected = name === 'corr' ? -1 : 1;
      const original = structuredClone([left, right]);
      for (const state of [all, kernel.merge(left, right), kernel.merge(right, left)]) {
        const result = kernel.finish(state);
        assert.ok(result !== null && Math.abs(result - expected) < 1e-14, name);
      }
      assert.deepEqual([left, right], original);
    }
  }
});
