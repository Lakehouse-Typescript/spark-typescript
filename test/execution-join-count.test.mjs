import assert from 'node:assert/strict';
import { test } from 'node:test';
import { countJoinedColumns } from '../dist/execution/join-count.js';

async function* batches(values) {
  yield { rowCount: values.length, vectors: [{ get: index => values[index] }] };
}

const key = ({ vectors }, row) => vectors[0].get(row);

test('counts duplicate column keys and skips nulls', async () => {
  assert.equal(await countJoinedColumns(
    batches([1, 1, 2, null]), batches([1, 1, null, 3]), key, key, {},
  ), 4n);
});

test('honors cancellation for empty inputs', async () => {
  const controller = new AbortController();
  controller.abort(new Error('Stopped'));
  await assert.rejects(countJoinedColumns(
    batches([]), batches([]), key, key, { signal: controller.signal },
  ), /Stopped/);
});
