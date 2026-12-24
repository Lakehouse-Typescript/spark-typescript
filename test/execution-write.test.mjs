import assert from 'node:assert/strict';
import test from 'node:test';
import { writeInput, encodeWriteRows } from '../dist/execution/index.js';

test('writes stream from vectors with one borrowed row per batch and a static suffix', async () => {
  const seen = new Set();
  let reads = 0;
  const input = writeInput(() => assert.fail('opened row scan'), async function* () {
    for (const rowCount of [2, 0, 3]) {
      yield { rowCount, vectors: [{ get: () => ++reads }] };
    }
  }, ['fixed']);
  const output = encodeWriteRows(input, row => {
    seen.add(row);
    return [...row];
  });
  assert.deepEqual((await output.next()).value, [1, 'fixed']);
  assert.equal(reads, 1);
  assert.deepEqual(await Array.fromAsync(output), [2, 3, 4, 5].map(n => [n, 'fixed']));
  assert.equal(seen.size, 2);
});

test('row consumers retain the row interface and never open column scans', async () => {
  for (const suffix of [[], [null]]) {
    const input = writeInput(async function* () { yield [1]; yield [2]; },
      () => assert.fail('opened column scan'), suffix);
    assert.deepEqual(await Array.fromAsync(input), [[1, ...suffix], [2, ...suffix]]);
  }
});

test('aborting or failing conversion closes the source before the next vector read', async () => {
  for (const abort of [false, true]) {
    const controller = new AbortController();
    let closed = false, reads = 0;
    const input = writeInput(() => assert.fail(), async function* () {
      try { yield { rowCount: 100, vectors: [{ get: () => ++reads }] }; }
      finally { closed = true; }
    }, []);
    const output = encodeWriteRows(input, ([n]) => {
      if (n === 2) throw new Error('conversion');
      return n;
    }, controller.signal);
    await output.next();
    if (abort) controller.abort();
    await assert.rejects(output.next(), abort ? { name: 'AbortError' } : /conversion/);
    assert.equal(closed, true);
    assert.equal(reads, abort ? 1 : 2);
  }
});

test('native column input counts completed chunks and preserves static values', async () => {
  const { offerIcebergColumns } = await import('../dist/execution/index.js');
  const input = writeInput(() => assert.fail(), async function* () {
    yield { rowCount: 9000, vectors: [{ get: i => i }] };
  }, ['fixed']);
  const output = {};
  let count = 0;
  offerIcebergColumns(output, input, ['id', 'tag'], (value, slot, offset) => {
    if (!slot) assert.equal(value, count + offset);
    return value;
  }, n => { count += n; });
  const source = output[Symbol.for('iceberg-typescript.write-columns.v1')];
  assert.deepEqual(source.names, ['id', 'tag']);
  for await (const batch of source.batches()) {
    assert.ok(batch.rowCount <= 4096);
    for (let i = 0; i < batch.rowCount; i++) {
      assert.equal(batch.get(i, 0), count + i);
      assert.equal(batch.get(i, 1), 'fixed');
    }
  }
  assert.equal(count, 9000);
});
