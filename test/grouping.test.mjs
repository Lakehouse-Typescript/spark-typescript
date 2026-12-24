import assert from 'node:assert/strict';
import test from 'node:test';
import { WorkingMemory } from 'spark-typescript/execution';
import { createGrouping } from 'spark-typescript/execution/spill';

async function* stream(rows) { yield* rows; }

function fixture(force) {
  const budget = new WorkingMemory(16384, {
    rowBytes: () => 128, valueBytes: () => 8, exceeded: () => new RangeError('memory'),
  });
  let restored = 0;
  const runtime = createGrouping({
    spill: {
      workingMemory: () => budget, limit: () => 4 * 1024 * 1024,
      error: (_, message) => new Error(message), exceeded: name => new RangeError(name),
    },
    forceSpill: () => force,
    isMemoryLimit: error => error.message === 'memory',
    hashKey: value => value, keyPart: JSON.stringify, rowKey: JSON.stringify,
    restore(states) { restored++; return states; },
    nullValue: null, mask: value => value, stringKey: value => value,
  });
  return { runtime, budget, restored: () => restored };
}

const initial = row => ({ row, accumulators: [{ sum: 0 }] });
const operations = {
  initial, empty: () => initial([]),
  result: group => [group.accumulators[0].sum],
  accumulate(group, row) { group.accumulators[0].sum += row.at(-1); },
};
const data = [[1, 'x', null, 1], [2, 'x', 0, 2], [1, 'x', null, 4], [1, 'y', 0, 8]];
const keys = [row => row[0], row => row[1], row => row[2]];

test('hash grouping and disk grouping agree for zero through three keys', async () => {
  for (const force of [false, true]) {
    const { runtime, budget } = fixture(force);
    for (const [width, expected] of [[0, [15]], [1, [2, 13]], [2, [2, 5, 8]], [3, [2, 5, 8]]]) {
      const output = await Array.fromAsync(runtime.executeRowAggregates(
        keys.slice(0, width), operations, stream(data),
      ));
      assert.deepEqual(output.flat().sort((a, b) => a - b), expected);
      assert.equal(budget.availableBytes, 16384);
    }
    assert.deepEqual(await Array.fromAsync(runtime.executeRowAggregates([], operations, stream([]))), [[0]]);
  }
});

test('grouping sets retain masks and null-extend omitted positions', async () => {
  for (const force of [false, true]) {
    const { runtime, budget } = fixture(force);
    const output = await Array.fromAsync(runtime.executeGroupingSets(
      [0, 1], 2, { masks: () => [2n, 0n] }, keys.slice(0, 2), operations, stream(data),
    ));
    assert.deepEqual(output, [[13, 1, null, 1n], [2, 2, null, 1n], [15, null, null, 3n]]);
    assert.equal(budget.availableBytes, 16384);
  }
});

test('automatic aggregation spills partial states and counts each input once', async () => {
  const { runtime, budget, restored } = fixture(false);
  const rows = Array.from({ length: 600 }, (_, i) => [i % 200, 1]);
  let calls = 0;
  const output = await Array.fromAsync(runtime.executeAutomaticGroups(
    [keys[0]], {
      ...operations,
      accumulate(group, row) { calls++; operations.accumulate(group, row); },
      result: group => [group.row[0], group.accumulators[0].sum],
    }, stream(rows),
  ));
  assert.ok(restored() > 0);
  assert.equal(calls, rows.length);
  assert.deepEqual(output.sort((a, b) => a[0] - b[0]), rows.slice(0, 200).map(([i]) => [i, 3]));
  assert.equal(budget.availableBytes, 16384);
});

test('scalar column keys retain their identity across automatic spilling', async () => {
  const { runtime, budget, restored } = fixture(false);
  const rows = Array.from({ length: 900 }, (_, i) => [i % 300 || null, 1]);
  const vectors = [0, 1].map(column => ({ get: index => rows[index][column] }));
  const output = await Array.fromAsync(runtime.executeAutomaticGroups(
    [keys[0]], {
      ...operations,
      result: group => [group.row[0], group.accumulators[0].sum],
    }, stream([]), undefined, undefined, undefined, {
      batches: stream([{ vectors, rowCount: rows.length }]),
      key: (columns, index) => JSON.stringify([columns[0].get(index)]),
      scalarKey: (columns, index) => columns[0].get(index),
      serializeScalarKey: key => JSON.stringify([key]),
      keep: (_columns, index) => index < 600,
      row: (columns, index) => columns.map(column => column.get(index)),
      accumulate: (group, columns, index) => {
        group.accumulators[0].sum += columns[1].get(index);
      },
    },
  ));
  assert.ok(restored() > 0);
  assert.equal(output.length, 300);
  assert.ok(output.every(([, count]) => count === 2));
  assert.equal(new Set(output.map(([key]) => key)).size, 300);
  assert.equal(budget.availableBytes, 16384);
});
