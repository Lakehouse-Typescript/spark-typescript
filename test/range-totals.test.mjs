import assert from 'node:assert/strict';
import test from 'node:test';
import { bigintRangeTotals, rangeTableProvider } from 'spark-typescript/columnar';

test('range totals preserve every prefix bound across signs and strides', async () => {
  for (let start = -12; start <= 12; start++) {
    for (let step = -5; step <= 5; step++) {
      if (!step) continue;
      for (let count = 0; count <= 12; count++) {
        let total = 0n, low = 0n, high = 0n;
        for (let i = 0; i < count; i++) {
          total += BigInt(start + i * step);
          if (total < low) { low = total; }
          if (total > high) { high = total; }
        }
        assert.deepEqual(bigintRangeTotals(BigInt(start), BigInt(step), BigInt(count)),
          { count: BigInt(count), total, low, high });
      }
    }
  }
  const source = rangeTableProvider(5n, -6n, -2n);
  const plan = { keys: [], calls: [{ op: 'sum', slot: 0 }, { op: 'count', slot: null }] };
  const [group] = await Array.fromAsync(source.aggregatePartitions({ columns: ['id'] }, plan));
  assert.deepEqual(group.states[0], bigintRangeTotals(5n, -2n, 6n));
  assert.equal(group.states[1].count, 6n);
  assert.equal(source.aggregatePartitions({ columns: ['id'] }, { ...plan, keys: [0] }), undefined);
  for (const value of [true, false]) {
    const filtered = { ...plan, filter: { kind: 'literal', value } };
    const [result] = await Array.fromAsync(source.aggregatePartitions({ columns: ['id'] }, filtered));
    assert.equal(result.states[1].count, value ? 6n : 0n);
  }
});

test('range aggregation intersects filters in source order and preserves prefix bounds', async () => {
  const columns = ['id'];
  const compare = (op, value) => ({ kind: 'compare', slot: 0, op, value });
  const tests = {
    '=': (a, b) => a === b,
    '<': (a, b) => a < b,
    '<=': (a, b) => a <= b,
    '>': (a, b) => a > b,
    '>=': (a, b) => a >= b,
  };
  for (const step of [3n, -3n]) {
    const start = step > 0n ? -14n : 13n;
    const source = rangeTableProvider(start, start + 10n * step, step);
    const values = Array.from({ length: 10 }, (_, i) => start + BigInt(i) * step);
    const filter = { kind: 'and', left: compare('>=', -11n), right: compare('<', 11n) };
    for (const [op, accepts] of Object.entries(tests)) {
      for (let edge = -16n; edge <= 16n; edge++) {
        const callFilter = compare(op, edge);
        const plan = { keys: [], filter, calls: [
          { op: 'count', slot: null, filter: callFilter }, { op: 'sum', slot: 0, filter: callFilter },
        ] };
        const [group] = await Array.fromAsync(source.aggregatePartitions({ columns }, plan));
        let count = 0n, total = 0n, low = 0n, high = 0n;
        for (const id of values) {
          if (id < -11n || id >= 11n || !accepts(id, edge)) { continue; }
          count++;
          total += id;
          if (total < low) { low = total; }
          if (total > high) { high = total; }
        }
        assert.deepEqual(group.states, [{ count, total: 0n, low: 0n, high: 0n }, { count, total, low, high }]);
      }
    }
    for (const unsupported of [compare('!=', 2n), { ...compare('=', 1n), slot: 2 }]) {
      const calls = [{ op: 'count', slot: null, filter: unsupported }];
      assert.equal(source.aggregatePartitions({ columns }, { keys: [], calls }), undefined);
    }
  }
});
