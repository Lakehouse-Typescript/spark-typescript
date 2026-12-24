import assert from 'node:assert/strict';
import test from 'node:test';
import { orderedColumnBatches, rankingHeap, rankColumnPartition } from '../dist/execution/index.js';

async function* batches() {
  for (const data of [[2, 2, 4], [], [1, 3, 2]]) {
    yield { vectors: [{ get: i => data[i] }], rowCount: data.length };
  }
}

test('partition ranking reuses visible keys and skips rejected payloads across batches', async () => {
  const reads = [];
  let visible = 0, computed = 0, hidden = 0;
  const result = await rankColumnPartition(
    batches(), rankingHeap((a, b) => a[0] - b[0], 2),
    [
      { defer: true, read: c => { visible++; return c.vectors[0].get(c.index); } },
      { defer: true, read: c => { reads.push(c.index); return 'payload' + c.index; } },
      { defer: false, read: () => ++computed },
    ],
    [{ slot: 0 }, { slot: 0 }, { read: () => ++hidden }],
  );
  assert.deepEqual(result, [
    { row: [1, 'payload0', 4], keys: [1, 1, 4], position: 3 },
    { row: [2, 'payload0', 1], keys: [2, 2, 1], position: 0 },
  ]);
  assert.deepEqual([visible, computed, hidden], [6, 6, 6]);
  assert.deepEqual(reads, [0, 1, 0]);
});

test('rejected rows still surface errors in eager expressions', async () => {
  await assert.rejects(rankColumnPartition(
    batches(), rankingHeap((a, b) => a[0] - b[0], 1),
    [{ defer: false, read: c => {
      if (c.index === 2) throw new Error('expression failed');
      return c.index;
    } }],
    [{ slot: 0 }],
  ), /expression failed/);
});

test('ordered batches retain projected values and reuse repeated keys', async () => {
  let reads = 0;
  const records = [];
  for await (const batch of orderedColumnBatches(
    batches(), [{ read: c => { reads++; return c.vectors[0].get(c.index); } }],
    [{ slot: 0 }, { slot: 0 }, { read: c => c.index }],
  )) {
    records.push(...batch);
  }
  assert.equal(reads, 6);
  assert.deepEqual(records.map(r => r.row), [[2], [2], [4], [1], [3], [2]]);
  assert.deepEqual(records[2].keys, [4, 4, 2]);
});

test('column ranking and ordering honor cancellation', async () => {
  const controller = new AbortController();
  const signal = controller.signal;
  const stream = orderedColumnBatches(batches(), [], [], signal);
  const batch = (await stream.next()).value;
  batch.next();
  controller.abort();
  assert.throws(() => batch.next(), { name: 'AbortError' });
  await stream.return();
  await assert.rejects(rankColumnPartition(
    batches(), rankingHeap(() => 0, 1), [], [], signal,
  ), { name: 'AbortError' });
});
