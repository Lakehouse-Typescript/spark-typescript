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
