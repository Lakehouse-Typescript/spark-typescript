import assert from 'node:assert/strict';
import test from 'node:test';
import { bigintRange, columnVector } from 'spark-typescript/columnar';
import { borrowedColumnProjections, filterColumnBatches, pageColumnBatches, projectColumns } from 'spark-typescript/execution';

async function* batches(...inputs) { yield* inputs; }

test('filter preserves identity for full matches and skips nonempty inputs with no matches', async () => {
  const batch = { rowCount: 4, vectors: [columnVector([1, 2, 3, 4])] };
  const [same] = await Array.fromAsync(filterColumnBatches(batches(batch), () => true));
  assert.equal(same, batch);
  assert.deepEqual(await Array.fromAsync(filterColumnBatches(batches(batch), () => false)), []);
});

test('selection and projection keep payloads lazy and preserve decimal receivers', async () => {
  let reads = 0;
  const payload = {
    get(i) { reads++; return i === 2 ? null : i; },
    decimalCoefficient(i) { assert.equal(this, payload); return i === 2 ? null : BigInt(i); },
  };
  const input = { rowCount: 5, vectors: [columnVector([1, 0, 1, 1, 0]), payload] };
  const [result] = await Array.fromAsync(filterColumnBatches(
    batches(input), ({ vectors, index }) => vectors[0].get(index) === 1,
  ));
  const { vectors: [left, right] } = projectColumns(result, [1, 1]);
  assert.equal(reads, 0);
  assert.equal(left, right);
  assert.deepEqual([0, 1, 2].map(i => left.decimalCoefficient(i)), [0n, null, 3n]);
  assert.deepEqual([0, 1, 2].map(i => left.get(i)), [0, null, 3]);
  assert.throws(() => left.get(3), RangeError);
  assert.throws(() => projectColumns(result, [2]), RangeError);
});

test('selection buffers grow across the 16-bit boundary and compose', async () => {
  for (const n of [65536, 65537, 70000]) {
    const source = bigintRange(0n, BigInt(n)).batches(undefined, n);
    const odd = filterColumnBatches(source, ({ index }) => index % 2 === 1);
    const [result] = await Array.fromAsync(filterColumnBatches(odd, ({ index }) => index % 3 === 0));
    assert.equal(result.rowCount, Math.ceil((n - 1) / 6));
    for (let i = 0; i < result.rowCount; i++) assert.equal(result.vectors[0].get(i), BigInt(6 * i + 1));
  }
});

test('abort on the final predicate releases upstream without yielding a partial batch', async () => {
  const controller = new AbortController();
  let closed = false;
  async function* input() {
    try { yield { rowCount: 1, vectors: [] }; } finally { closed = true; }
  }
  const output = filterColumnBatches(input(), () => {
    controller.abort();
    return true;
  }, controller.signal);
  await assert.rejects(output.next(), { name: 'AbortError' });
  assert.equal(closed, true);
});

test('bounded filters stop before the next predicate or batch', async () => {
  async function* input() {
    yield { rowCount: 6, vectors: [columnVector([1, 2, 3, 4, 5, 6])] };
    throw new Error('read another batch');
  }
  for (const positions of [[0, 1], [1, 3]]) {
    const selected = filterColumnBatches(input(), ({ index }) => {
      assert.ok(index <= positions[1]);
      return positions.includes(index);
    }, undefined, 2);
    const [batch] = await Array.fromAsync(selected);
    assert.equal(batch.rowCount, 2);
    assert.deepEqual([0, 1].map(i => batch.vectors[0].get(i)), positions.map(i => i + 1));
  }
  assert.deepEqual(await Array.fromAsync(filterColumnBatches(input(), () => true, undefined, 0)), []);
});

test('range top-N scans only ordered candidates in either direction', async () => {
  const { rangeTableProvider } = await import('spark-typescript/columnar');
  for (const [start, end, step] of [[0n, 20n, 3n], [20n, -1n, -3n], [0n, 0n, 1n]]) {
    const source = rangeTableProvider(start, end, step);
    const columns = source.columns;
    for (const direction of [1, -1]) {
      const batches = await Array.fromAsync(source.scan({
        columns, partitionTopN: { capacity: 3, keys: [{ slot: 0, direction, nullsFirst: false }] },
      }));
      const actual = batches.flatMap(({ rowCount, vectors }) =>
        Array.from({ length: rowCount }, (_, i) => vectors[0].get(i)));
      const full = await Array.fromAsync(source.scan({ columns }));
      const expected = full.flatMap(({ rowCount, vectors }) =>
        Array.from({ length: rowCount }, (_, i) => vectors[0].get(i)))
        .sort((a, b) => a < b ? -direction : a > b ? direction : 0).slice(0, 3);
      assert.deepEqual(actual, expected);
    }
  }
});

test('paged projections visit skipped rows once and close upstream at the limit', async () => {
  const skipped = [];
  let closed = false;
  async function* input() {
    try {
      for (const part of [[0, 1], [2, 3, 4]]) {
        yield { rowCount: part.length, vectors: [columnVector(part)] };
      }
      assert.fail('extra page');
    } finally {
      closed = true;
    }
  }
  const pages = pageColumnBatches(input(), 3, 1, undefined,
    (vectors, index) => skipped.push(vectors[0].get(index)));
  const result = await Array.fromAsync(pages, batch => batch.vectors[0].get(0));
  assert.deepEqual(result, [3]);
  assert.deepEqual(skipped, [0, 1, 2]);
  assert.equal(closed, true);
});

test('borrowed projections reuse storage and skip rejected payloads across chunks', async () => {
  const input = batches({ rowCount: 3000, vectors: [{get(i) {
    assert.equal(i % 2, 0);
    return i;
  }}] });
  const stream = borrowedColumnProjections(input, [
    cursor => cursor.vectors[0].get(cursor.index),
  ], cursor => cursor.index % 2 === 0);
  let first;
  let count = 0;
  for await (const batch of stream) {
    for (const row of batch) {
      first ??= row;
      assert.equal(row, first);
      assert.equal(row[0], count++ * 2);
    }
  }
  assert.equal(count, 1500);
});
