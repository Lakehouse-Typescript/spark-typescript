import assert from 'node:assert/strict';
import { existsSync } from 'node:fs';
import { mkdir, mkdtemp, readdir, readFile, rm, truncate, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { constants as zlibConstants, deflateSync, gzipSync, zstdCompressSync } from 'node:zlib';

import { none, SparkConf, SparkContext, StorageLevel } from '../dist/index.js';
import { createOwnedTemporaryDirectory } from '../dist/temp-directory.js';
import { formatTextRow, LineSplitter } from '../dist/text-lines.js';

const posixOnly = { skip: process.platform === 'win32' };

function start(t, master = 'local[2]', conf = {}) {
  const settings = new SparkConf().setMaster(master);
  for (const [key, value] of Object.entries(conf)) settings.set(key, String(value));
  const context = new SparkContext(settings);
  t.after(() => context.stop());
  return context;
}

async function temporary(t) {
  const directory = await mkdtemp(join(tmpdir(), 'spark-io-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  return directory;
}

test('late attempts of a failed save cannot change a later one', async (t) => {
  const context = start(t);
  const base = await temporary(t);
  const output = join(base, 'out');
  const gate = Promise.withResolvers();
  const failing = context.parallelize([1, 2], 2).mapPartitionsWithIndex(async function* (index) {
    if (index === 0) throw new Error('boom');
    await gate.promise;
    yield 'late';
  });
  await assert.rejects(failing.saveAsTextFile(output), /boom/);
  assert.deepEqual(await readdir(base), []);
  await context.parallelize(['a', 'b'], 2).saveAsTextFile(output);
  gate.resolve();
  await delay(50);
  assert.deepEqual((await readdir(output)).sort(), ['_SUCCESS', 'part-00000', 'part-00001']);
  assert.equal(await readFile(join(output, 'part-00001'), 'utf8'), 'b\n');
  await assert.rejects(context.parallelize(['c'], 1).saveAsTextFile(output), { code: 'EEXIST' });
  assert.equal(await readFile(join(output, 'part-00000'), 'utf8'), 'a\n');
});

test('failed saves report the task error and leave nothing behind', async (t) => {
  const context = start(t, 'local[4]');
  const base = await temporary(t);
  const rows = Array.from({ length: 200 }, (_, index) => index);
  for (let round = 0; round < 10; round += 1) {
    const output = join(base, String(round));
    await assert.rejects(context.parallelize(rows, 100).map(async (value) => {
      if (value === 90) {
        await delay(1);
        throw new Error('boom');
      }
      return value;
    }).saveAsTextFile(output), /boom/);
    assert.equal(existsSync(output), false);
  }
  assert.deepEqual(await readdir(base), []);
});

test('saved objects are written as JSON', async (t) => {
  const context = start(t);
  const output = join(await temporary(t), 'out');
  await context.parallelize([
    { id: 1n, tags: new Set(['a']) }, [{ nested: new Map([['k', 1]]) }], ['x', 1], null, 'text',
  ], 1).saveAsTextFile(output);
  assert.equal(await readFile(join(output, 'part-00000'), 'utf8'),
    '{"id":"1","tags":["a"]}\n[{"nested":[["k",1]]}]\nx,1\nnull\ntext\n');
});

test('piped commands keep output that descendants write after the command exits', posixOnly, async (t) => {
  const context = start(t);
  assert.deepEqual(
    await context.parallelize([1], 1)
      .pipe(['sh', '-c', '(sleep 0.2; echo late) & echo early']).collect(),
    ['early', 'late'],
  );
});

test('a background process cannot keep a pipe open forever', posixOnly, async (t) => {
  const context = start(t);
  const warnings = t.mock.method(process, 'emitWarning', () => {});
  const schedule = globalThis.setTimeout;
  const timers = t.mock.method(globalThis, 'setTimeout', (callback, wait, ...args) =>
    schedule(callback, wait === 10_000 ? 100 : wait, ...args));
  // Read to EOF so the command always gets the ten-second grace period.
  const rows = await context.parallelize([1], 1)
    .pipe(['sh', '-c', 'cat >/dev/null; sleep 60 & echo started'])
    .collect({ signal: AbortSignal.timeout(5_000) });
  assert.deepEqual(rows, ['started']);
  assert.ok(timers.mock.calls.some(({ arguments: [, wait] }) => wait === 10_000));
  assert.match(warnings.mock.calls[0].arguments[0], /stopped background processes of sh/);
});

test('piped commands may close their input before they finish', posixOnly, async (t) => {
  const context = start(t);
  const rows = Array.from({ length: 50_000 }, (_, index) => `row-${index}`);
  assert.deepEqual(
    await context.parallelize(rows, 1)
      .pipe(['sh', '-c', 'exec 0<&-; sleep 0.2; echo finished']).collect(),
    ['finished'],
  );
  assert.deepEqual(await context.parallelize(rows, 1).pipe(['head', '-n', '1']).collect(), ['row-0']);
  await assert.rejects(
    context.parallelize(rows, 1).pipe(['sh', '-c', 'exec 0<&-; exit 4']).collect(), /code 4/,
  );
});

test('a cancelled pipe does not wait for descendants in other process groups', {
  skip: process.platform !== 'linux',
}, async (t) => {
  const context = start(t);
  const controller = new AbortController();
  const running = context.parallelize([1], 1)
    .pipe(['sh', '-c', 'setsid sleep 5 & wait']).collect({ signal: controller.signal });
  setTimeout(() => controller.abort(), 100);
  await assert.rejects(running);
  const startedAt = performance.now();
  await context.stop();
  assert.ok(performance.now() - startedAt < 3_000);
});

test('lines end only at line feeds and carriage returns', async (t) => {
  const context = start(t);
  const directory = await temporary(t);
  const file = join(directory, 'lines.jsonl');
  const lines = ['a\u2028b', 'c\u2029d', 'e\u0085f', '', 'g\u000bh', 'é'.repeat(70_000), 'last'];
  for (const separator of ['\n', '\r\n', '\r']) {
    await writeFile(file, lines.join(separator));
    for (const partitions of [1, 2, 5]) {
      assert.deepEqual(await context.textFile(file, partitions).collect(), lines);
    }
  }
  if (process.platform !== 'win32') {
    assert.deepEqual(await context.parallelize(['a\u2028b'], 1).pipe('cat').collect(), ['a\u2028b']);
  }
});

test('line splitting does not depend on where the text is divided', () => {
  const text = 'one\r\ntwo\n\r\rthree\n\nfour\r';
  const expected = ['one', 'two', '', '', 'three', '', 'four'];
  for (let first = 0; first <= text.length; first += 1) {
    for (let second = first; second <= text.length; second += 1) {
      const splitter = new LineSplitter();
      const lines = [text.slice(0, first), text.slice(first, second), text.slice(second)]
        .flatMap((chunk) => splitter.push(chunk));
      assert.deepEqual([...lines, ...splitter.finish()], expected);
    }
  }
});

test('compressed text is read as one split and unknown formats are rejected', async (t) => {
  const context = start(t);
  const directory = await temporary(t);
  const rows = Array.from({ length: 20_000 }, (_, index) => `row-${index}`);
  const text = `${rows.join('\n')}\n`;
  await writeFile(join(directory, 'a.txt.gz'),
    Buffer.concat([gzipSync(text.slice(0, 1_000)), gzipSync(text.slice(1_000))]));
  await writeFile(join(directory, 'b.deflate'), deflateSync('deflated\n'));
  await writeFile(join(directory, 'c.zst'), zstdCompressSync('\uFEFFzstd\n'));
  await writeFile(join(directory, 'd.txt'), 'plain');
  const expected = [...rows, 'deflated', 'zstd', 'plain'];
  for (const partitions of [1, 3, 8]) {
    assert.deepEqual(await context.textFile(directory, partitions).collect(), expected);
  }
  assert.deepEqual(await context.wholeTextFiles(join(directory, 'b.deflate')).values().collect(),
    ['deflated\n']);
  assert.deepEqual([...(await context.binaryFiles(join(directory, 'b.deflate')).values().collect())[0]],
    [...deflateSync('deflated\n')]);

  const damaged = join(directory, 'damaged.gz');
  await writeFile(damaged, 'not compressed');
  await assert.rejects(context.textFile(damaged).collect(), /Cannot decompress .*damaged\.gz/);
  await writeFile(damaged, gzipSync(text).subarray(0, 2_000));
  await assert.rejects(context.textFile(damaged).collect(), /Cannot decompress/);
  const unsupported = join(directory, 'rows.bz2');
  await writeFile(unsupported, 'BZh9');
  await assert.rejects(context.textFile(unsupported).collect(), { code: 'UNSUPPORTED_OPERATION' });
});

test('a byte order mark is dropped only at the start of a text file', async (t) => {
  const context = start(t);
  const file = join(await temporary(t), 'marked.csv');
  await writeFile(file, '\uFEFFid\n\uFEFF1\n');
  assert.deepEqual(await context.textFile(file, 2).collect(), ['id', '\uFEFF1']);
  assert.deepEqual(await context.wholeTextFiles(file).values().collect(), ['\uFEFFid\n\uFEFF1\n']);
});

test('patterns may name hidden directories', async (t) => {
  const context = start(t);
  const directory = await temporary(t);
  for (const name of ['_work', '.cache', '_other', 'plain']) {
    await mkdir(join(directory, name));
    await writeFile(join(directory, name, 'a.txt'), `${name}\n`);
    await writeFile(join(directory, name, '_hidden.txt'), 'hidden\n');
  }
  const read = (...path) => context.textFile(join(directory, ...path), 1).collect();
  assert.deepEqual(await read('_work', '*.txt'), ['_work']);
  assert.deepEqual(await read('.cache', '*.txt'), ['.cache']);
  assert.deepEqual(await read('*', 'a.txt'), ['plain']);

  // A name counts only where the pattern spells it out.
  await mkdir(join(directory, '_work', '_work'));
  await writeFile(join(directory, '_work', '_work', 'a.txt'), 'nested\n');
  assert.deepEqual(await read('_work', '*'), ['_work']);
  assert.deepEqual(await read('_work', '**', 'a.txt'), ['_work']);
  assert.deepEqual(await read('_work', '_work', '*'), ['nested']);
  assert.deepEqual(await read('**', '_work', 'a.txt'), ['nested', '_work']);
  assert.deepEqual(await read('{_other,plain}', 'a.txt'), ['_other', 'plain']);
  await assert.rejects(read('_wor?', 'a.txt'), /ENOENT/);
});

test('input paths report what is wrong with them', async (t) => {
  const context = start(t);
  const directory = await temporary(t);
  await writeFile(join(directory, 'a.txt'), 'a\n');
  await writeFile(join(directory, 'bad.gz'), 'not compressed');
  const read = (path) => context.textFile(path, 1).collect();
  assert.deepEqual(await read(`${join(directory, 'a.txt')},${join(directory, '*.txt')}`), ['a', 'a']);
  await assert.rejects(read(join(directory, 'missing.txt')), /ENOENT/);
  await assert.rejects(read(join(directory, 'a.txt', 'child')), /ENOTDIR/);
  await assert.rejects(read(join(directory, '*.csv')), /ENOENT/);
  await assert.rejects(read(join(directory, 'a\0b')), /null bytes/);
  await assert.rejects(read(join(directory, 'bad.gz')), /Cannot decompress .*bad\.gz/);
});

test('damaged checkpoints are rejected', async (t) => {
  const context = start(t);
  context.setCheckpointDir(await temporary(t));
  const create = async () => {
    const rdd = context.parallelize([1, 2, 3, 4, 5, 6], 2).map((value) => value * 2);
    rdd.checkpoint();
    await rdd.count();
    assert.deepEqual(await rdd.collect(), [2, 4, 6, 8, 10, 12]);
    return [rdd, join(rdd.getCheckpointFile(), 'part-00001')];
  };
  const [shortened, shortenedFile] = await create();
  await truncate(shortenedFile, 0);
  await assert.rejects(shortened.collect(), /incomplete/);
  const [flipped, flippedFile] = await create();
  const bytes = await readFile(flippedFile);
  bytes[bytes.length - 25] ^= 0x10;
  await writeFile(flippedFile, bytes);
  await assert.rejects(flipped.collect(), /damaged/);
});

test('class instances are not written to disk without their class', async (t) => {
  class Point { constructor(x) { this.x = x; } norm() { return Math.abs(this.x); } }
  const context = start(t);
  context.setCheckpointDir(await temporary(t));
  const points = () => context.parallelize([-1, 2], 1).map((x) => ({ point: [new Point(x)] }));
  await assert.rejects(points().persist(StorageLevel.DISK_ONLY).collect(),
    { code: 'UNSUPPORTED_OPERATION' });
  const checkpointed = points();
  checkpointed.checkpoint();
  await assert.rejects(checkpointed.count(), { code: 'UNSUPPORTED_OPERATION' });
  const cached = points().persist(StorageLevel.MEMORY_AND_DISK);
  assert.deepEqual(await cached.map(({ point: [value] }) => value.norm()).collect(), [1, 2]);
  assert.deepEqual(await cached.map(({ point: [value] }) => value.norm()).collect(), [1, 2]);
  const builtIns = [{ when: new Date(0), map: new Map([[1, new Set([2])]]), bytes: Buffer.from('a'),
    error: new RangeError('r'), bare: Object.create(null) }];
  assert.equal((await context.parallelize(builtIns, 1).persist(StorageLevel.DISK_ONLY).collect()).length, 1);
});

test('changing the result of an action does not change cached rows', async (t) => {
  const context = start(t);
  for (const level of [StorageLevel.MEMORY_ONLY, StorageLevel.MEMORY_AND_DISK]) {
    const cached = context.parallelize([3, 1, 2], 2).map((x) => ({ x })).persist(level);
    const byX = (left, right) => left.x - right.x;
    const approximate = await cached.countByValueApprox(1000);
    const results = [
      ...await cached.collect(), ...(await cached.collectPartitions()).flat(),
      ...await cached.filter(() => true).collect(), ...await cached.take(3), await cached.first(),
      ...await cached.takeOrdered(3, byX), await cached.max(byX), await cached.reduce((left) => left),
      ...await cached.takeSample(false, 3, 1), ...await Array.fromAsync(cached.toLocalIterator()),
      ...(await cached.countByValue()).keys(), await cached.fold(null, (left, right) => left ?? right),
      ...(await approximate.getFinalValue()).keys(),
      await cached.treeReduce((left) => left),
      await cached.treeAggregate(null, (left, right) => left ?? right, (left, right) => left ?? right),
    ];
    for (const row of results) row.x = 99;
    assert.deepEqual(await cached.collect(), [{ x: 3 }, { x: 1 }, { x: 2 }]);
  }
});

test('an action computes a disk partition itself when another action fails', async (t) => {
  const context = start(t, 'local[4]');
  let calls = 0;
  const cached = context.parallelize([1, 2, 3], 1).map(async (value) => {
    await delay(5);
    if (calls++ === 1) throw new Error('flaky');
    return value;
  }).persist(StorageLevel.DISK_ONLY);
  const results = await Promise.allSettled([cached.collect(), cached.collect(), cached.collect()]);
  assert.deepEqual(results.map(({ status }) => status), ['rejected', 'fulfilled', 'fulfilled']);
});

test('numeric actions and samples stop when they are cancelled', async (t) => {
  const context = start(t);
  for (const action of [
    (rows, options) => rows.stats(options), (rows, options) => rows.sum(options),
    (rows, options) => rows.histogram([0, 10], options),
    (rows, options) => rows.takeSample(false, 5, 1, options),
  ]) {
    // A plain range may finish from metadata. Cancel once a real scan starts.
    const controller = new AbortController();
    let visited = 0;
    const rows = context.range(0, 5_000_000, 1, 2).map(value => {
      if (++visited === 1) setImmediate(() => controller.abort());
      return value;
    });
    await assert.rejects(action(rows, { signal: controller.signal }), { name: 'AbortError' });
    assert.ok(visited > 0 && visited < 5_000_000);
  }
});

test('histogram bounds are not rounded away from whole numbers', async (t) => {
  const context = start(t);
  const values = context.range(0, 26, 1, 2);
  const [bounds, counts] = await values.histogram(25);
  assert.deepEqual(bounds, Array.from({ length: 26 }, (_, index) => index));
  assert.deepEqual(counts, [...Array(24).fill(1n), 2n]);
  assert.deepEqual(await values.histogram([-Infinity, 10, Infinity]),
    [[-Infinity, 10, Infinity], [10n, 16n]]);
  const [wide] = await context.parallelize([-Number.MAX_VALUE, Number.MAX_VALUE], 1).histogram(2);
  assert.deepEqual(wide, [-Number.MAX_VALUE, 0, Number.MAX_VALUE]);
  await assert.rejects(values.histogram([0, NaN]), /strictly increasing/);
});

test('ranges are divided like parallelized collections', async (t) => {
  const context = start(t);
  for (const [length, partitions] of [[8, 3], [2, 5], [10, 4], [0, 2]]) {
    const rows = Array.from({ length }, (_, index) => index);
    assert.deepEqual(await context.range(0, length, 1, partitions).collectPartitions(),
      await context.parallelize(rows, partitions).collectPartitions());
    assert.equal(await context.range(0, length, 1, partitions).count(), BigInt(length));
  }
});

test('coalesced partitions are grouped like Spark groups them', async (t) => {
  const context = start(t);
  const group = (partitions, target) => context.range(0, partitions, 1, partitions)
    .coalesce(target).collectPartitions();
  assert.deepEqual(await group(3, 2), [[0], [1, 2]]);
  assert.deepEqual(await group(5, 2), [[0, 1], [2, 3, 4]]);
  assert.deepEqual(await group(7, 3), [[0, 1], [2, 3], [4, 5, 6]]);
  assert.deepEqual(await group(2, 5), [[0], [1]]);
});

test('metrics include the error of a failed take', async (t) => {
  const context = start(t);
  await assert.rejects(context.parallelize([1], 1).map(() => { throw new Error('broken'); }).take(1));
  assert.equal(context.metrics(0)?.status, 'failed');
  assert.equal(context.metrics(0)?.errorMessage, 'broken');
});

test('temporary directories of other systems are kept', async (t) => {
  const base = await temporary(t);
  const prefix = 'spark-typescript-cache-';
  const own = await createOwnedTemporaryDirectory(base, prefix);
  const marker = JSON.parse(await readFile(join(own, '.owner.json'), 'utf8'));
  assert.equal(marker.pid, process.pid);
  for (const [name, system] of [['dead', marker.system], ['container', 'another-host pid:[1]']]) {
    await mkdir(join(base, prefix + name));
    await writeFile(join(base, prefix + name, '.owner.json'),
      JSON.stringify({ version: 2, pid: 2_147_483_647, system }));
  }
  await createOwnedTemporaryDirectory(base, prefix);
  assert.equal(existsSync(own), true);
  assert.equal(existsSync(join(base, `${prefix}container`)), true);
  assert.equal(existsSync(join(base, `${prefix}dead`)), false);
});

test('objects without a JSON form are written as text', () => {
  const circular = {};
  circular.self = circular;
  assert.equal(formatTextRow(circular), '[object Object]');
  assert.equal(formatTextRow({ id: 1n, tags: new Set(['a']), byKey: new Map([['b', 2]]) }),
    '{"id":"1","tags":["a"],"byKey":[["b",2]]}');
  assert.equal(formatTextRow(undefined), 'null');
  assert.equal(formatTextRow(Object.assign(Object.create(null), { id: 1 })), '{"id":1}');
  // The text of a value does not decide how it is written.
  assert.equal(formatTextRow(new Error('failed: [object Object]')), 'Error: failed: [object Object]');
  assert.equal(formatTextRow(['id', 'got [object Object]', [1, null]]), 'id,got [object Object],1,');
  assert.equal(formatTextRow(['id', [{ a: 1 }]]), '["id",[{"a":1}]]');
  const list = [1];
  list.push(list);
  assert.equal(formatTextRow(list), '1,');
});

test('zstd files may hold several frames and must be complete', async (t) => {
  const context = start(t);
  const directory = await temporary(t);
  const read = async (name, ...parts) => {
    await writeFile(join(directory, name), Buffer.concat(parts));
    return context.textFile(join(directory, name)).collect();
  };
  const skippable = Buffer.from([0x50, 0x2a, 0x4d, 0x18, 3, 0, 0, 0, 1, 2, 3]);
  const checked = (text) => zstdCompressSync(text, {
    params: { [zlibConstants.ZSTD_c_checksumFlag]: 1 },
  });
  assert.deepEqual(
    await read('frames.zst', skippable, zstdCompressSync('one\n'), skippable, checked('two\nth'), zstdCompressSync('ree')),
    ['one', 'two', 'three'],
  );
  assert.deepEqual(await context.wholeTextFiles(join(directory, 'frames.zst')).values().collect(),
    ['one\ntwo\nthree']);
  // Large enough for several blocks, chunks and frame header forms.
  const rows = Array.from({ length: 60_000 }, (_, index) => `${index}-${(index * 7_919) % 100_003}`);
  const large = checked(`${rows.join('\n')}\n`);
  assert.deepEqual(await read('large.zst', large, large), [...rows, ...rows]);
  assert.deepEqual(await read('repeated.zst', zstdCompressSync('x'.repeat(400_000))), ['x'.repeat(400_000)]);
  assert.deepEqual(await read('empty.zst'), []);

  for (const length of [3, 5, 9, large.length >> 1, large.length - 1]) {
    await assert.rejects(read('cut.zst', large.subarray(0, length)),
      /Cannot decompress .*cut\.zst: unexpected end of file/, `cut after ${length} bytes`);
  }
  await assert.rejects(read('cut.zst', skippable.subarray(0, 10)), /unexpected end of file/);
  await assert.rejects(read('extra.zst', zstdCompressSync('one'), Buffer.from('extra')), /Cannot decompress/);
});

test('output of a finished command is read after a busy period', posixOnly, async (t) => {
  const context = start(t);
  const controller = new AbortController();
  const warnings = t.mock.method(process, 'emitWarning', () => {});
  const command = `process.stdin.once('data', () => process.stdout.write(
    ('z'.repeat(10_000) + '\\n').repeat(29), () => process.exit(0)))`;
  const piped = context.parallelize([1, 2], 1).map(async (value) => {
    if (value === 2) await delay(20_000, undefined, { signal: controller.signal });
    return 'x'.repeat(10_000);
  }).pipe([process.execPath, '-e', command]).collect();
  // The other partition blocks the driver for longer than the limit of one second.
  const busy = context.range(0, 10_000, 1, 1).map((value) => {
    const end = performance.now() + 80;
    while (performance.now() < end);
    return value;
  }).collect({ signal: controller.signal });
  busy.catch(() => undefined);
  try {
    const rows = await piped;
    assert.equal(rows.length, 29);
    assert.ok(rows.every((row) => row.length === 10_000));
    assert.equal(warnings.mock.callCount(), 0);
  } finally {
    controller.abort();
  }
});

test('a pipe stops background processes that outlive it', { skip: process.platform !== 'linux' }, async (t) => {
  const context = start(t);
  const run = (command) => context.parallelize([1], 1).pipe(['sh', '-c', command]);
  const waitForExit = async (pid) => {
    for (let attempt = 0; attempt < 300; attempt += 1) {
      const state = await readFile(`/proc/${pid}/stat`, 'utf8').catch(() => ') Z');
      if (/\) Z/u.test(state)) return true;
      await delay(10);
    }
    process.kill(pid, 'SIGKILL');
    return false;
  };
  const [redirected] = await run('sleep 30 >/dev/null 2>&1 & echo $!').collect();
  assert.ok(await waitForExit(Number(redirected)), 'redirected output');
  // This one ignores the request to stop, so it has to be killed.
  const [stubborn] = await run('(trap "" TERM; exec sleep 30) & echo $!; exec sleep 30').take(1);
  assert.ok(await waitForExit(Number(stubborn)), 'ignored signal');
});

test('copies of cached rows hold only the visible bytes of a view', async (t) => {
  const context = start(t);
  const shared = new Uint8Array(100_000).fill(7);
  const cached = context.range(0, 4, 1, 1).map((index) => shared.subarray(index * 10, index * 10 + 10)).cache();
  for (const row of await cached.collect()) {
    assert.deepEqual([...row], Array(10).fill(7));
    assert.equal(row.buffer.byteLength, 10);
  }
  const view = context.parallelize([1], 1).map(() => new DataView(shared.buffer, 5, 2)).cache();
  assert.equal((await view.first()).byteLength, 2);
});

test('rows that cannot be copied do not affect other cached rows', async (t) => {
  const context = start(t);
  class Point { x = 1; }
  const cached = context.parallelize([new Point(), { x: 1 }], 1).cache();
  const [point, plain] = await cached.collect();
  assert.ok(point instanceof Point);
  plain.x = 9;
  assert.deepEqual((await cached.collect())[1], { x: 1 });
  const joined = context.parallelizePairs([[1, 'a']], 1).leftOuterJoin(context.parallelizePairs([], 1)).cache();
  assert.equal((await joined.collect())[0][1][1], none);
});
