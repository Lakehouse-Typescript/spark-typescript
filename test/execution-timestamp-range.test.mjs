import test from 'node:test';
import assert from 'node:assert/strict';
import { timestampDayRange } from '../dist/execution/index.js';

test('UTC timestamp ranges match date comparisons across both midnights', () => {
  const comparisons = {
    eq: (a, b) => a === b, neq: (a, b) => a !== b, lt: (a, b) => a < b,
    lte: (a, b) => a <= b, gt: (a, b) => a > b, gte: (a, b) => a >= b,
  };
  function matches(p, t) {
    if (p.op === 'and') return p.predicates.every(child => matches(child, t));
    if (p.op === 'or') return p.predicates.some(child => matches(child, t));
    return comparisons[p.op](t, p.value);
  }
  for (const precision of ['ns', 'us']) {
    const width = precision === 'ns' ? 86400000000000n : 86400000000n;
    for (const day of [-1, 0, 1]) {
      for (const [op, compare] of Object.entries(comparisons)) {
        const range = timestampDayRange('ts', day, precision, op);
        for (const offset of [-1n, 0n, width - 1n, width]) {
          assert.equal(matches(range, BigInt(day) * width + offset),
            compare(offset < 0n ? -1 : offset >= width ? 1 : 0, 0));
        }
      }
    }
  }
  for (const day of [-106752, 106751]) {
    assert.equal(timestampDayRange('ts', day, 'ns', 'eq'), undefined);
    assert.ok(timestampDayRange('ts', day, 'us', 'eq'));
  }
});
