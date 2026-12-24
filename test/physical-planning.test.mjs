import assert from 'node:assert/strict';
import test from 'node:test';
import {
  columnVector, compileInnerJoin, createColumnGrouping, planInnerJoin, planSelect,
  rankColumnBatches, rankingHeap, sumExactColumns, estimateProjectionBytes, scaleInputBytes,
} from 'spark-typescript/execution';

test('scales retained byte estimates through filters and projections', () => {
  const input = { estimatedRows: 100, estimatedBytes: 10000 };
  assert.equal(scaleInputBytes(input, 25), 2500);
  assert.equal(estimateProjectionBytes(input, 25, [0, 1],
    { estimatedRows: 100, estimatedBytes: 4000 }), 1000);
  assert.equal(estimateProjectionBytes(input, 25, [0, 1]), 2500);
  assert.equal(estimateProjectionBytes(input, 25, [0, 0]), 5000);
  assert.equal(estimateProjectionBytes(input, 25, []), 800);
  assert.equal(scaleInputBytes({ estimatedRows: 0, estimatedBytes: 0 }, 0), 0);
  assert.equal(scaleInputBytes({ estimatedRows: 0, estimatedBytes: 0 }, 1), undefined);
  assert.equal(scaleInputBytes({ estimatedRows: 1, estimatedBytes: NaN }, 1), undefined);
  assert.equal(scaleInputBytes(input, -1), undefined);
});

test('cost and greedy planners join connected inputs before cartesian products', () => {
  for (const size of [3, 8, 9, 34]) {
    const inputs = Array.from({ length: size }, (_, i) => ({
      kind: 'input', relation: i, sources: 1n << BigInt(i), estimatedRows: i + 1,
    }));
    const columns = inputs.map(input => ({ source: input.sources, column: { distinctValues: 5 } }));
    const keys = columns.slice(1).map((column, i) => [column, columns[i]]);
    const { plan, strategy } = planInnerJoin(inputs, keys);
    assert.equal(strategy, size <= 8 ? 'cost' : 'greedy');
    assert.equal(plan.sources, (1n << BigInt(size)) - 1n);
    function visit(node) {
      if (node.kind === 'input') return;
      const { left, right } = node;
      assert.ok(keys.some(([a, b]) =>
        (a.source & left.sources && b.source & right.sources) ||
        (b.source & left.sources && a.source & right.sources)));
      visit(left);
      visit(right);
    }
    visit(plan);
  }
  assert.throws(() => planInnerJoin([], []), RangeError);
});

test('physical stages retain input identity and gate bounded ranking', () => {
  const source = { operator: 'Scan' };
  const base = {
    source, filter: true, pushed: true, aggregate: false, having: false,
    windows: false, columns: ['a'], distinct: false, ordered: true, capacity: 4096,
    residual: false, subqueries: false, partitions: true, columnar: true, limit: 4095, offset: 1,
  };
  const stages = planSelect(base);
  assert.equal(stages.partitionTopN, true);
  assert.equal(stages.columnSort, true);
  assert.equal(stages.plan.inputs[0], stages.sortStep);
  assert.equal(stages.sortStep.operator, 'TopN');
  assert.equal(stages.filterStep.inputs[0], source);
  for (const change of [{ capacity: 4097 }, { residual: true }, { subqueries: true },
    { aggregate: true }, { windows: true }, { distinct: true }]) {
    const plan = planSelect({ ...base, ...change });
    assert.equal(plan.columnSort, false);
    assert.equal(plan.partitionTopN, false);
  }
});

test('exact sums promote independently and skip entirely null columns', () => {
  const values = [[Number.MAX_SAFE_INTEGER, 2, -1], [null, 10n, -3], [null, null, null]];
  const output = [];
  sumExactColumns(3, values.map(column => i => column[i]), (...args) => output.push(args));
  assert.deepEqual(output, [[0, 9007199254740992n, 3], [1, 7n, 2]]);
});

test('column ranking avoids reading rejected payloads across batch boundaries', async () => {
  const heap = rankingHeap((a, b) => a[0] - b[0], 2);
  const reads = [];
  async function* input() {
    for (const keys of [[1, 2, 4], [3, 2, 0]]) {
      yield { rowCount: keys.length, vectors: [columnVector(keys), {
        get(i) { reads.push(keys[i]); return keys[i]; },
      }] };
    }
  }
  const rows = await rankColumnBatches(input(), heap, [1], vectors => [i => vectors[0].get(i)]);
  assert.deepEqual(rows, [[0], [1]]);
  assert.deepEqual(reads, [1, 2, 0]);
});

test('expression grouping reads only bound slots and preserves first examples', async () => {
  const runtime = createColumnGrouping({
    hashKey: v => v, rowKey: JSON.stringify, emptyKey: '', nullValue: null,
    directType: () => false, directColumn: () => false, estimatedDistinct: () => 3,
    requireValue: v => { assert.notEqual(v, undefined); return v; },
    reserveGroup() {},
  });
  async function* input() {
    yield { rowCount: 4, vectors: [columnVector([1, 2, 1, 2]), { get: () => assert.fail() }] };
  }
  const count = runtime.groupExpressionColumnBatches([row => row[0], row => row[0]], [{}, {}],
    () => new Map(), group => group.set('n', (group.get('n') ?? 0) + 1), [0]);
  assert.deepEqual((await count(input())).map(group => group.get('n')), [2, 2]);
  const run = runtime.groupExpressionColumnBatches([row => row[0]], [{}, {}],
    example => ({ example, count: 0 }), group => group.count++, [0]);
  assert.deepEqual(await run(input()), [
    { example: [1, null], count: 2 }, { example: [2, null], count: 2 },
  ]);
});

test('join compilation retains parent keys and applies each predicate once', () => {
  for (const size of [3, 9]) {
    const relations = Array.from({ length: size }, (_, i) => ({
      estimatedRows: i + 1, sources: 1n << BigInt(i),
    }));
    const all = (1n << BigInt(size)) - 1n;
    const required = new Set(['result']);
    const seen = [];
    const result = compileInnerJoin(relations, inputs => {
      const columns = inputs.map(({ sources }) => ({ source: sources, column: {} }));
      return [
        ...columns.slice(1).map((right, i) => ({
          expression: i, sources: columns[i].source | right.source,
          columns: [columns[i], right], key: [columns[i], right],
        })),
        { expression: 'residual', sources: all, columns: [{ column: 'parent' }] },
      ];
    }, (left, right, tests, output) => {
      const sources = left.sources | right.sources;
      assert.equal(tests.includes('residual'), sources === all);
      if (size > 8) assert.equal(output, undefined);
      else if (sources === all) assert.equal(output, required);
      else assert.ok(output.has('parent') && output.has('result'));
      seen.push(...tests);
      return { sources };
    }, required);
    assert.equal(result.sources, all);
    assert.deepEqual([...required], ['result']);
    assert.deepEqual(seen.sort(), [...relations.slice(1).map((_, i) => i), 'residual']);
  }
});
