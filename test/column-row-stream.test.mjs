import assert from 'node:assert/strict';
import test from 'node:test';
import { streamColumnRows } from 'spark-typescript/execution';

test('materializes only requested rows and closes the source on early return', async () => {
  let reads = 0;
  let closed = false;
  async function* source() {
    try {
      yield { rowCount: 4096, vectors: [{ get(index) { reads++; return index; } }] };
    } finally {
      closed = true;
    }
  }
  const rows = streamColumnRows(source());
  assert.equal(reads, 0);
  assert.deepEqual(await rows.next(), { value: [0], done: false });
  assert.equal(reads, 1);
  await rows.return();
  assert.equal(reads, 1);
  assert.equal(closed, true);
});

test('stops before reading another row after cancellation', async () => {
  const controller = new AbortController();
  let reads = 0;
  async function* source() {
    yield { rowCount: 2, vectors: [{ get(index) { reads++; return index; } }] };
  }
  const rows = streamColumnRows(source(), controller.signal);
  await rows.next();
  controller.abort(new Error('cancelled'));
  await assert.rejects(rows.next(), /cancelled/);
  assert.equal(reads, 1);
});
