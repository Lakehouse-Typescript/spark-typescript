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
          if (total < low) low = total;
          if (total > high) high = total;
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
  assert.equal(source.aggregatePartitions({ columns: ['id'] }, { ...plan, filter: { kind: 'literal', value: true } }), undefined);
});
