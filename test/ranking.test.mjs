import assert from 'node:assert/strict';
import test from 'node:test';
import { rankingHeap, sortInterruptibly } from 'spark-typescript/execution';

const compare = (left, right) => left[0] - right[0];

test('top-N agrees with a stable sort for repeated keys and reused scratch space', async () => {
  const keys = [0];
  const data = Array.from({ length: 513 }, (_, i) => ({ key: i * 37 % 19, i }));
  for (const capacity of [0, 1, 3, 32, 512, Infinity]) {
    let retained = 0;
    const heap = rankingHeap(compare, capacity, {
      bytes: entry => entry.row[0] + 1,
      adjust(delta) { retained += delta; },
    });
    for (const { key, i } of data) {
      keys[0] = key;
      heap.addLazy(keys, i, () => [i]);
    }
    const expected = data.toSorted((a, b) => a.key - b.key).slice(0, capacity);
    const actual = await heap.sorted(new AbortController().signal);
    assert.deepEqual(actual.map(entry => entry.row[0]), expected.map(entry => entry.i));
    assert.equal(retained, expected.reduce((total, item) => total + item.i + 1, 0));
  }
});

test('top-N skips rejected payloads and leaves retained entries intact on budget failure', () => {
  const heap = rankingHeap(compare, 1, {
    bytes: entry => entry.row[0],
    adjust(delta) { if (delta > 1) throw new Error('budget'); },
  });
  heap.add([1], [1], 0);
  heap.addLazy([1], 1, () => assert.fail('later tie'));
  assert.throws(() => heap.add([10], [0], 2), /budget/);
  assert.deepEqual(heap.sorted().map(entry => entry.row), [[1]]);
  assert.throws(() => rankingHeap(compare, -1), RangeError);
});

test('interruptible sorting observes cancellation during a large sort', async () => {
  const controller = new AbortController();
  const values = Array.from({ length: 40000 }, (_, i) => i);
  const pending = sortInterruptibly(values, (a, b) => a - b, controller.signal);
  controller.abort();
  await assert.rejects(pending, { name: 'AbortError' });
});
