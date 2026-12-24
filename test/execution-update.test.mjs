import assert from 'node:assert/strict';
import test from 'node:test';
import { constantUpdate, isConstantAssignment } from '../dist/execution/index.js';

test('constant patches evaluate lazily and survive writer mutation and retry', () => {
  let calls = 0;
  const update = constantUpdate(() => {
    if (++calls === 1) throw new Error('failed conversion');
    return { id: 42n, label: null, active: false };
  });
  assert.equal(calls, 0);
  assert.throws(update, /failed conversion/);
  update().id = 1n;
  assert.deepEqual(update(), { id: 42n, label: null, active: false });
  assert.equal(calls, 2);
});

test('mutable outputs are evaluated independently', () => {
  const update = constantUpdate(() => ({ bytes: new Uint8Array([42]) }));
  update().bytes.fill(0);
  assert.equal(update().bytes[0], 42);
  for (const type of ['call', 'ref', 'select', 'binary', 'unknown']) {
    assert.equal(isConstantAssignment({ type }), false);
  }
});
