import test from 'node:test';
import assert from 'node:assert/strict';
import { prepareWindowTree, prepareWindowCounts, prepareWindowPrefix } from '../dist/execution/index.js';

const concatenate = {
  create: () => ({ text: '' }),
  add: (state, row) => { state.text += row; },
  merge: (a, b) => ({ text: a.text + b.text }),
  finish: state => state.text,
};

test('frame tree preserves order and retries failed finalization', async () => {
  const read = await prepareWindowTree(['a', 'b', 'c', 'd', 'e'], {
    ...concatenate,
    finish({ text }) {
      if (text === 'bcde') throw new Error('overflow');
      return text;
    },
  });
  assert.equal(read(1, 4), 'bcd');
  assert.throws(() => read(1, 5), /overflow/);
  assert.throws(() => read(1, 5), /overflow/);
  assert.equal(read(0, 5), 'abcde');
});

test('count index charges four bytes per row and answers arbitrary ranges', async () => {
  let bytes = 0;
  const read = await prepareWindowCounts([false, true, true, false], {
    create: () => ({ count: 0n }),
    add(state, row) { if (row) state.count++; },
    finish: state => state.count,
  }, { reserveBytes: amount => { bytes += amount; } });
  assert.equal(bytes, 16);
  assert.equal(read(1, 4), 2n);
  assert.equal(read(2, 1), 0n);
  assert.equal(read(0, 2), 1n);
});

test('prefix visits each input at most once across repeated peers', async () => {
  const visited = [];
  const read = prepareWindowPrefix(['a', 'b', 'c'], concatenate, {
    async prepare(row) { visited.push(row); return row !== 'b'; },
  });
  assert.equal(await read(0, 2), 'a');
  assert.equal(await read(0, 2), 'a');
  assert.equal(await read(0, 3), 'ac');
  assert.deepEqual(visited, ['a', 'b', 'c']);
});
