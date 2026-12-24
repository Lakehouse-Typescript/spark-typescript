import assert from 'node:assert/strict';
import { mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { WorkingMemory } from 'spark-typescript/execution';
import { withJoinedCountIndex, buildJoinIndex, executeSpilledJoin, createMergeSourceIndex, createSorter, openAggregateSpill, openCountedJoinSpill, openJoinSpill, openSortSpill } from 'spark-typescript/execution/spill';

function fixture(t, limit = 4 * 1024 * 1024) {
  const directory = mkdtempSync(join(tmpdir(), 'spark-spill-test-'));
  const previous = process.env.TMPDIR;
  process.env.TMPDIR = directory;
  const bytes = 8192;
  const budget = new WorkingMemory(bytes, {
    valueBytes: () => 8, rowBytes: () => 128,
    exceeded: () => new RangeError('memory'),
  });
  t.after(() => {
    if (previous === undefined) delete process.env.TMPDIR;
    else process.env.TMPDIR = previous;
    try {
      assert.equal(budget.availableBytes, bytes);
      assert.deepEqual(readdirSync(directory), []);
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });
  const spill = {
    workingMemory: () => budget,
    limit: () => limit,
    error: (_, message) => new Error(message),
    exceeded: name => new RangeError(name),
  };
  return { directory, spill, budget };
}

test('external sort preserves input order on ties through multiple merge passes', async t => {
  const { directory, spill, budget } = fixture(t);
  const { sortRows } = createSorter({
    spill, compareOrder: (a, b) => a[0] - b[0], rowBytes: () => 512,
    isMemoryLimit: error => error.message === 'memory',
  });
  const data = Array.from({ length: 240 }, (_, i) => [i % 7, i]);
  async function* input() { yield* data; }
  const run = () => sortRows(input(), row => ({ row, keys: [row[0]] }), [], Infinity);
  const rows = run();
  await rows.next();
  if (process.platform !== 'win32') assert.equal(readdirSync(directory).length, 1);
  await rows.return();
  assert.deepEqual(readdirSync(directory), []);
  assert.equal(budget.availableBytes, 8192);
  assert.deepEqual(await Array.fromAsync(run()), data.toSorted((a, b) => a[0] - b[0]));
});

test('aggregate states survive disk storage and close is idempotent', t => {
  const { spill } = fixture(t);
  const store = openAggregateSpill(spill);
  try {
    store.add('k', [1n], [null], 2, [{ total: 5n }]);
    store.finish();
    assert.deepEqual([...store.rows()], [
      { key: 'k', row: [1n], values: [null], level: 2, states: [{ total: 5n }] },
    ]);
  } finally { store.close(); store.close(); }
});

test('join index separates numeric, bigint and string keys and tracks matches', t => {
  const { spill } = fixture(t);
  const store = openJoinSpill(spill);
  try {
    for (const key of [1, 1n, '1', null]) store.add(key, [key]);
    store.seal(true);
    const hits = [...store.candidates(1n)];
    assert.deepEqual(hits.map(hit => hit.row), [[1n]]);
    store.mark(hits[0].id);
    assert.deepEqual([...store.unmatched()].map(hit => hit.row), [[1], ['1'], [null]]);
  } finally { store.close(); }
});

test('counted spill keeps native and encoded key types distinct', t => {
  const { spill } = fixture(t);
  const keys = ['', '\0', 'a\0b', 'a', 'é', '漢', '🦉', '\ud800', '\ud801',
    '�', 0, 1, 1n, '1', 1.5, 1000000000, -1000000000, 9007199254740991,
    NaN, Infinity, -Infinity, 9007199254740992n];
  for (const deduplicate of [false, true]) {
    const store = openCountedJoinSpill(spill, undefined, deduplicate);
    try {
      for (const key of keys) store.addRepeated(key, [], 2);
      for (const key of keys) store.addRepeated(key, [], 3);
      store.seal(false);
      for (const key of keys) assert.equal(store.count(key), deduplicate ? 1 : 5);
      assert.equal(store.count('missing'), undefined);
      assert.equal(store.count(-0), deduplicate ? 1 : 5);
    } finally { store.close(); }
  }
});

test('setup and write failures release storage and expose the operator limit', t => {
  const { spill } = fixture(t, 8192);
  assert.throws(() => openJoinSpill(spill), /maxJoinSpillBytes/);
  const store = openSortSpill(spill);
  try {
    assert.throws(() => store.add(store.startRun(), 0, {
      row: ['x'.repeat(16384)], keys: [], position: 0,
    }), /maxSortSpillBytes/);
  } finally { store.close(); }
});

test('MERGE spills within the query budget and releases storage after cancellation', async t => {
  const { directory, spill } = fixture(t);
  const controller = new AbortController();
  const index = await createMergeSourceIndex(spill, controller.signal);
  try {
    for (let i = 0; i < 100; i++) {
      index.add(i % 5, {
        row: { id: i }, values: [BigInt(i)], matched: false, matchable: true,
      });
    }
    index.finishInput();
    assert.equal(readdirSync(directory).length, 1);
    assert.equal(index.size, 5);
    const first = index.matches(1)[Symbol.iterator]();
    const match = first.next().value;
    match.matched = true;
    match.patchKeys = ['id'];
    first.return();
    const [saved] = index.matches(1);
    assert.equal(saved.matched, true);
    assert.deepEqual(saved.patchKeys, ['id']);
    assert.equal(Array.from(index.representatives()).length, 5);
    controller.abort();
    assert.throws(() => index.get(1), { name: 'AbortError' });
  } finally {
    index.close();
    index.close();
  }
});

test('probe-only join storage retains exact keys and duplicate insertion order', t => {
  const {spill} = fixture(t);
  const keys = ['', '\0', 'é', '漢', '\ud800', '\ud801', '�', '🦉', 1, 1n, '1', -0, NaN];
  for (const keepBuild of [false, true]) {
    const store = openJoinSpill(spill, undefined, keepBuild);
    try {
      for (const key of keys) store.add(key, [key, 0]);
      for (const key of keys.toReversed()) store.add(key, [key, 1]);
      store.seal(keepBuild);
      for (const key of keys) {
        assert.deepEqual([...store.candidates(key)].map(hit => hit.row), [[key, 0], [key, 1]]);
      }
      assert.equal([...store.candidates(0)].length, 2);
      assert.deepEqual([...store.candidates('missing')], []);
    } finally { store.close(); }
  }
});

test('automatic counted spill transfers every duplicate and skips payload serialization', async t => {
  const {spill, budget} = fixture(t, 8192);
  const memory = budget.reserve('join');
  let scans = 0;
  async function* build() {
    scans++;
    // A discarded payload cannot be serialized by V8.
    for (let i = 0; i < 300; i++) yield [i % 3, () => i];
    for (let i = 3; i < 300; i++) yield [i, () => i];
  }
  const key = row => row[0];
  const index = await buildJoinIndex({
    rows: build, key, keepBuild: false, countBuildKeys: true, memory,
    keyBytes: () => 8, canSpill: error => error.message === 'memory',
    policy: spill,
  });
  assert.equal(index.kind, 'spill');
  const options = {
    mode: 'pairs', policy: spill, build, buildKey: key, probeKey: key,
    keepBuild: false, keepProbe: true, countBuildKeys: true,
    async *probe() { yield [1]; yield [9]; yield [0]; },
    match: row => row, unmatchedProbe: row => row, unmatchedBuild: assert.fail,
  };
  const rows = await Array.fromAsync(executeSpilledJoin(options, undefined, index));
  assert.deepEqual(rows, [...Array(100).fill([1]), [9], ...Array(100).fill([0])]);
  assert.equal(scans, 1);
  const controller = new AbortController();
  const stream = executeSpilledJoin(options, controller.signal);
  assert.deepEqual((await stream.next()).value, [1]);
  controller.abort();
  await assert.rejects(stream.next(), {name: 'AbortError'});
});

test('column count overflow transfers partial groups without reopening the source', async t => {
  const {spill, budget, directory} = fixture(t);
  let scans = 0;
  let reads = 0;
  const values = [null, 0, 0, ...Array.from({length: 2300}, (_, i) => i), 0, 299];
  async function* scan() {
    assert.equal(++scans, 1);
    for (const part of [values.slice(0, 220), values.slice(220)]) {
      yield {rowCount: part.length, vectors: [{get: i => part[i]}]};
    }
  }
  await withJoinedCountIndex(scan, (batch, row) => {
    reads++;
    return batch.vectors[0].get(row);
  }, {
    memory: budget.reserve('counts'), policy: spill, signal: undefined,
    canSpill: e => e.message === 'memory',
  }, async counts => {
    assert.equal(readdirSync(directory).length, 1);
    for (let i = 0; i < 2300; i++) {
      assert.equal(counts.get(i), i === 0 ? 4 : i === 299 ? 2 : 1);
    }
    assert.equal(counts.get(2300), undefined);
  });
  assert.equal(reads, values.length);
});

test('column count overflow closes the spill on source failure', async t => {
  const {spill, budget, directory} = fixture(t);
  async function* scan() {
    yield {rowCount: 2300, vectors: []};
    assert.equal(readdirSync(directory).length, 1);
    throw new Error('source failed');
  }
  await assert.rejects(withJoinedCountIndex(scan, (_, row) => row, {
    memory: budget.reserve('counts'), policy: spill, signal: undefined,
    canSpill: e => e.message === 'memory',
  }, assert.fail), /source failed/);
});

test('dense integer partitions fit 1,536 distinct keys in 8 KiB without spill', async t => {
  const {spill, budget, directory} = fixture(t);
  const keys = Array.from({length: 1536}, (_, i) => (i * 257) % 1536 - 768);
  keys.push(...keys, '0', 0n, Number.MIN_SAFE_INTEGER, Number.MAX_SAFE_INTEGER, null);
  async function* scan() { yield {rowCount: keys.length, vectors: []}; }
  await withJoinedCountIndex(scan, (_, row) => keys[row], {
    memory: budget.reserve('counts'), policy: spill, signal: undefined,
    canSpill: assert.fail,
  }, async counts => {
    assert.deepEqual(readdirSync(directory), []);
    for (let i = -768; i < 768; i++) assert.equal(counts.get(i), 2);
    for (const key of ['0', 0n, Number.MIN_SAFE_INTEGER, Number.MAX_SAFE_INTEGER]) {
      assert.equal(counts.get(key), 1);
    }
    assert.equal(counts.get(-769), undefined);
    assert.equal(counts.get(768), undefined);
  });
});

test('column hash builds read only keys and retain filter samples once per key', async t => {
  const {spill} = fixture(t);
  for (const sample of [false, true]) {
    let samples = 0;
    const keys = [1, 1, null, 2];
    const result = await buildJoinIndex({
      rows: assert.fail, batches: undefined, key: assert.fail,
      columnBatches: (async function* () {
        yield {rowCount: keys.length, vectors: [{get: i => keys[i]}, {get: assert.fail}]};
      })(),
      columnKey: (vectors, row) => vectors[0].get(row),
      columnRow: sample ? (vectors, row) => {
        samples++;
        return [vectors[0].get(row)];
      } : undefined,
      keepBuild: false, countBuildKeys: true, deduplicateBuildKeys: sample,
      keyBytes: () => 8, canSpill: assert.fail, policy: spill,
    });
    assert.equal(result.kind, 'memory');
    assert.equal(result.index.size, 2);
    assert.equal(result.index.get(1).multiplicity, sample ? 1 : 2);
    assert.equal(samples, sample ? 2 : 0);
    if (sample) assert.deepEqual(result.index.get(1).row, [1]);
    else assert.equal(result.index.get(1).row, result.index.get(2).row);
  }
});

test('compact count partitions compare colliding keys and survive growth and spill', async t => {
  const {directory, spill} = fixture(t, 32 << 20);
  // The first two strings share the same 32-bit hash and length.
  const special = ['sq4t805', 's2j8win', 'sq4t805', '', '\0', 'é', 'λ', '\ud800',
    'x'.repeat(255), 'y'.repeat(256), 1n, 1, '1'];
  for (const overflow of [false, true]) {
    const limit = 8 << 20;
    const budget = new WorkingMemory(limit, {
      valueBytes: key => typeof key === 'string' ? key.length * 2 : 8,
      rowBytes: () => 128, exceeded: () => new RangeError('memory'),
    });
    const size = overflow ? 45_000 : 20_000;
    const prefix = 'k'.repeat(200);
    async function* scan() {
      yield {rowCount: special.length, vectors: [], special: true};
      yield {rowCount: size, vectors: []};
      yield {rowCount: special.length, vectors: [], special: true};
    }
    await withJoinedCountIndex(scan, (batch, row) => batch.special ? special[row] : prefix + row, {
      memory: budget.reserve('counts'), policy: {...spill, workingMemory: () => budget},
      signal: undefined, canSpill: e => e.message === 'memory',
    }, async counts => {
      assert.equal(readdirSync(directory).length, overflow ? 1 : 0);
      for (const key of special) assert.equal(counts.get(key), key === 'sq4t805' ? 4 : 2);
      assert.equal(counts.get('no match'), undefined);
      for (let i = 0; i < size; i++) assert.equal(counts.get(prefix + i), 1);
    });
    assert.equal(budget.availableBytes, limit);
  }
});
