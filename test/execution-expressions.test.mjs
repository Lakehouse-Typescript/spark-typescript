import assert from 'node:assert/strict';
import test from 'node:test';
import { createExpressionKernels } from 'spark-typescript/execution';

const kernels = createExpressionKernels({
  truth: value => value,
  boolean: value => value,
  promote: value => Number(value),
  equal: (a, b) => a === null || b === null ? null : a === b,
  compare: (a, b) => a - b,
  day: value => value.day,
  decimal: value => value?.coefficient === undefined ? undefined : value,
});
const read = value => () => value;
const unexpected = () => { throw new Error('unexpected evaluation'); };

test('row and cursor kernels short circuit three-valued logic and CASE', () => {
  for (const a of [true, false, null]) {
    for (const b of [true, false, null]) {
      const and = kernels.logical('AND', read(a), a === false ? unexpected : read(b));
      const or = kernels.logical('OR', read(a), a === true ? unexpected : read(b));
      assert.equal(and(), [a, b].includes(false) ? false : a === null || b === null ? null : true);
      assert.equal(or(), [a, b].includes(true) ? true : a === null || b === null ? null : false);
    }
  }
  const choose = kernels.choose(read('2'), [
    { when: read(1), value: unexpected, target: 'number' },
    { when: read(2), value: row => row.index, target: 'number' },
    { when: unexpected, value: unexpected },
  ], unexpected, value => value);
  assert.equal(choose({ index: 7 }), 7);
  assert.equal(kernels.membership(read(1), [read(null), read(1), unexpected], false)(), true);
  assert.equal(kernels.membership(read(2), [read(null), read(1)], true)(), null);
  assert.equal(kernels.membership(read(null), [unexpected], false)(), null);
});

test('comparisons handle nulls, dates and independent range coercions', () => {
  assert.equal(kernels.comparison('IS DISTINCT FROM', read(null), read(null))(), false);
  assert.equal(kernels.comparison('IS NOT DISTINCT FROM', read(null), read(1))(), false);
  assert.equal(kernels.comparison('=', read(null), read(1))(), null);
  assert.equal(kernels.comparison('<=', read({ day: 0 }), read({ day: 1 }), undefined, true)(), true);
  assert.equal(kernels.between(read(2), read(null), read('1'), false, undefined, 'number')(), false);
  assert.equal(kernels.between(read(2), read(null), read('3'), false, undefined, 'number')(), null);
});

test('decimal memoization isolates scales, caches null and stops on low reuse', () => {
  let calls = 0;
  const evaluate = kernels.decimalConstant(x => x, value => {
    calls++;
    return value.scale === 1 ? null : value.scale;
  });
  const first = { coefficient: 1n, scale: 1 };
  assert.equal(evaluate(first), null);
  assert.equal(evaluate(first), null);
  assert.equal(calls, 1);
  assert.equal(evaluate({ ...first, scale: 2 }), 2);
  for (let n = 2n; n <= 65n; n++) evaluate({ coefficient: n, scale: 1 });
  evaluate(first);
  assert.equal(calls, 67);
});

test('computed vectors evaluate the select list once per requested row', async () => {
  const { computedColumnBatches } = await import('spark-typescript/execution');
  const visits = [];
  async function* input() {
    yield { rowCount: 2, vectors: [
      { get: index => { visits.push(index); return index; } },
      { get: unexpected },
    ] };
  }
  const id = ({ vectors, index }) => vectors[0].get(index);
  const second = cursor => {
    if (id(cursor) === 1) throw new Error('invalid projection');
    return null;
  };
  const [batch] = await Array.fromAsync(computedColumnBatches(input(), [id, second]));
  assert.deepEqual(visits, []);
  assert.equal(batch.vectors[0].get(0), 0);
  assert.equal(batch.vectors[1].get(0), null);
  assert.deepEqual(visits, [0]);
  assert.throws(() => batch.vectors[0].get(1), /invalid projection/);
  assert.throws(() => batch.vectors[0].get(2), RangeError);
});

test('sequential projection reuses only complete results and resets at batch boundaries', async () => {
  const { computedColumnBatches } = await import('spark-typescript/execution');
  let visits = 0;
  let fail = true;
  async function* input() {
    for (const base of [0, 10]) {
      yield { rowCount: 3, vectors: [{ get: i => base + i }] };
    }
  }
  const id = ({ vectors, index }) => vectors[0].get(index);
  const expressions = [
    cursor => { visits++; return id(cursor); },
    cursor => {
      if (id(cursor) === 1 && fail) {
        fail = false;
        throw new Error('failed projection');
      }
      return id(cursor) * 2;
    },
  ];
  const source = computedColumnBatches(input(), expressions, undefined, 'sequential');
  const { vectors: [first, second] } = (await source.next()).value;
  assert.equal(second.get(0), 0);
  assert.equal(first.get(0), 0);
  assert.equal(visits, 1);
  assert.throws(() => first.get(1), /failed projection/);
  assert.equal(second.get(1), 2);
  assert.equal(first.get(1), 1);
  assert.equal(visits, 3);
  assert.equal(first.get(2), 2);
  assert.throws(() => first.get(0), /cannot rewind/);
  const next = (await source.next()).value;
  assert.equal(next.vectors[0].get(0), 10);
  await source.return();

  const random = computedColumnBatches(input(), expressions);
  const batch = (await random.next()).value;
  assert.equal(batch.vectors[0].get(0), 0);
  assert.equal(batch.vectors[0].get(2), 2);
  const before = visits;
  assert.equal(batch.vectors[1].get(0), 0);
  assert.equal(visits, before);
  await random.return();
});
