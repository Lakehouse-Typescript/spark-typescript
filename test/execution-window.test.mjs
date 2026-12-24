import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collectWindowPartitions, evaluateWindowPartition, windowNtile, windowRanking,
} from '../dist/execution/index.js';

test('partition collection retains input positions and charges each key once', async () => {
  const orders = [], keys = [];
  const groups = await collectWindowPartitions([5, 2, 3], x => x % 2, x => -x,
    undefined, order => orders.push(order), key => keys.push(key));
  assert.deepEqual(orders, [-5, -2, -3]);
  assert.deepEqual(keys, [1, 0]);
  assert.deepEqual(groups.get(1), [
    { output: 5, position: 0, order: -5 }, { output: 3, position: 2, order: -3 },
  ]);
});

test('window ranking uses peer boundaries and distributes larger tiles first', async () => {
  const rows = [1, 1, 3, 4, 4];
  for (const [name, expected] of Object.entries({
    row_number: [1, 2, 3, 4, 5], rank: [1, 1, 3, 4, 4], dense_rank: [1, 1, 2, 3, 3],
    percent_rank: [0, 0, 0.5, 0.75, 0.75], cume_dist: [0.4, 0.4, 0.6, 1, 1],
    3: [1, 1, 2, 2, 3], 8: [1, 2, 3, 4, 5],
  })) {
    const values = [];
    const read = Number(name) ? windowNtile(Number(name), rows.length) : windowRanking(name, rows.length);
    await evaluateWindowPartition(rows, Object.is, read, (_, value) => values.push(value));
    assert.deepEqual(values, expected, name);
  }
});

test('aborted asynchronous evaluation cannot publish a stale value', async () => {
  const controller = new AbortController();
  await assert.rejects(evaluateWindowPartition([1], undefined, async () => {
    await Promise.resolve();
    controller.abort(new Error('cancelled'));
    return 1;
  }, () => assert.fail('unexpected output'), controller.signal), /cancelled/);
});
