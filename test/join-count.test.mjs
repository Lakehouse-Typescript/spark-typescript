import assert from 'node:assert/strict';
import test from 'node:test';
import { addJoinedCount, countJoinColumns, packJoinedCounts } from 'spark-typescript/execution';

test('worker transport preserves signed limits and declines wrapping keys', () => {
  const min = -(1n << 63n);
  const max = -min - 1n;
  const packed = packJoinedCounts(new Map([[min, 1], [max, 2]]));
  assert.deepEqual([...packed.keys], [min, max]);
  assert.deepEqual([...packed.counts], [1, 2]);
  for (const key of [min - 1n, max + 1n, 1n << 64n, 1.5, '1']) {
    assert.equal(packJoinedCounts(new Map([[0, 1], [key, 2]])), undefined);
  }
});

test('partial counts promote to bigint and charge memory once per group', () => {
  const counts = new Map();
  const charges = [];
  const memory = { value: key => charges.push(key), adjust: () => {} };
  for (const amount of [Number.MAX_SAFE_INTEGER, 2, 3]) addJoinedCount(counts, 1, amount, memory);
  assert.deepEqual(charges, [1]);
  assert.equal(counts.get(1), BigInt(Number.MAX_SAFE_INTEGER) + 5n);
  assert.equal(packJoinedCounts(counts), undefined);
});

test('counting closes capped scans and respects pre-aborted signals', async () => {
  let closed = false;
  async function* scan() {
    try {
      yield { rowCount: 2, vectors: [{ get: index => index }] };
      assert.fail('read after cap');
    } finally {
      closed = true;
    }
  }
  const count = options => countJoinColumns(scan(), 0, 0, x => x, () => () => true, x => x, options);
  assert.equal(await count({maxKeys: 1}), undefined);
  assert.equal(closed, true);
  await assert.rejects(count({signal: AbortSignal.abort()}), {name: 'AbortError'});
});

test('composite equality reads exact decimal coefficients and skips null suffixes', async () => {
  const {compositeColumnKey} = await import('spark-typescript/execution');
  const key = compositeColumnKey([1, 0, 2], [undefined, 3, undefined], v => 's' + v);
  const batch = {rowCount: 3, vectors: [
    {get: assert.fail, decimalCoefficient: i => [9007199254740993210n, null, 0n][i]},
    {get: () => 'a:1'},
    {get: i => { assert.notEqual(i, 1); return i === 2 ? null : 'é'; }},
  ]};
  assert.equal(key(batch, 0), '4:sa:120:n9007199254740993.212:sé');
  assert.equal(key(batch, 1), null);
  assert.equal(key(batch, 2), null);
});
