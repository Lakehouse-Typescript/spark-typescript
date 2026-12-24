import assert from 'node:assert/strict';
import test from 'node:test';
import { streamResultBatches } from 'spark-typescript/execution';

test('row fallback snapshots reused input rows without reading the next page', async () => {
  let reads = 0;
  let closed = false;
  const batches = streamResultBatches({
    width: 1,
    async *rows() {
      const row = [0];
      try {
        for (; row[0] < 5; row[0]++) {
          reads++;
          yield row;
        }
      } finally { closed = true; }
    },
  }, { batchSize: 2 });
  const { value } = await batches.next();
  assert.equal(reads, 2);
  assert.deepEqual([value.vectors[0].get(0), value.vectors[0].get(1)], [0, 1]);
  await batches.return();
  assert.ok(closed);
});

test('borrowed slices retain decimal accessors and copied batches own binary data', async () => {
  const bytes = new Uint8Array([7]);
  const vector = {
    get() { return { bytes }; },
    decimalCoefficient(i) { assert.equal(this, vector); return BigInt(i); },
  };
  const source = {
    width: 1,
    async *columns() {
      yield { vectors: [vector], rowCount: 4 };
      bytes[0] = 9;
    },
    rows() { throw new Error('row fallback'); },
  };
  const pages = streamResultBatches(source, { batchSize: 2 });
  await pages.next();
  const { value } = await pages.next();
  assert.equal(value.vectors[0].decimalCoefficient(1), 3n);
  assert.throws(() => value.vectors[0].decimalCoefficient(2), RangeError);
  await pages.return();
  const [owned] = await Array.fromAsync(streamResultBatches(source, { copy: true }));
  assert.equal(bytes[0], 9);
  assert.equal(owned.vectors[0].get(0).bytes[0], 7);
});

test('buffered results reject missing and extra fields while preserving SQL nulls', async () => {
  const stream = streamResultBatches({
    width: 1,
    async *rows() { yield [null]; yield []; yield [1, 2]; yield [undefined]; },
  });
  const { value } = await stream.next();
  assert.equal(value.vectors[0].get(0), null);
  for (const index of [1, 2, 3]) {
    assert.throws(() => value.vectors[0].get(index), /does not match its schema/);
  }
  await stream.return();
});
