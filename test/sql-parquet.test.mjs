import { SparkConf, SparkContext, SparkWorkerServer } from 'spark-typescript';
import assert from 'node:assert/strict';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import test from 'node:test';
import { writeParquet } from 'parquet-typescript';
import { SparkSession } from 'spark-typescript/sql';

const schema = [{ name: 'id', type: 'long', required: true }, { name: 'label', type: 'string' }];
function session(t) {
  const spark = new SparkSession();
  t.after(() => spark.stop());
  return spark;
}

test('Parquet frames defer file reads and preserve bigint, nulls and SQL filters', async t => {
  const spark = session(t);
  const dir = await mkdtemp(join(tmpdir(), 'spark-parquet-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const path = join(dir, 'data.parquet');
  const frame = spark.read.parquet(path);
  const filtered = frame.filter('id > 1').select('label', 'id');
  const large = (1n << 61n) + 3n;
  await writeFile(path, writeParquet(schema, [
    { id: 1n, label: 'one' }, { id: 2n, label: null }, { id: large, label: 'large' },
  ], { compression: 'snappy' }));
  assert.deepEqual(await frame.columns(), ['id', 'label']);
  assert.equal(await frame.count(), 3n);
  assert.deepEqual(await filtered.collect(), [[null, 2n], ['large', large]]);
  assert.equal(await filtered.count(), 2n);
  assert.deepEqual(await spark.read.parquet(pathToFileURL(path).href).limit(1).collect(), [[1n, 'one']]);
  await writeFile(path, writeParquet(schema, []));
  assert.deepEqual(await frame.collect(), []);
  assert.equal(await frame.count(), 0n);
});

test('registered filesystems use bounded ranges, metadata counts and projected batches', async t => {
  const spark = session(t);
  const data = writeParquet(schema, Array.from({length: 8300}, (_, id) => ({
    id: BigInt(id), label: String(id).repeat(32),
  })), {compression:'uncompressed', rowGroupSizeBytes: 131072});
  let bytes = 0;
  const fs = {
    async size(path) { assert.equal(path, '/data.parquet'); return data.length; },
    async *readRange(_path, start, end) {
      bytes += end - start;
      const mid = Math.floor((start + end) / 2);
      yield data.subarray(start, mid);
      yield data.subarray(mid, end);
    },
  };
  const frame = spark.read.parquet('memory://bucket/data.parquet');
  spark.sparkContext.registerFileSystem('memory://bucket', fs);
  assert.equal(bytes, 0);
  assert.equal(await frame.count(), 8300n);
  assert.ok(bytes > 0 && bytes < data.length / 4);
  bytes = 0;
  let count = 0;
  for await (const batch of frame.select('id').toColumnBatches({batchSize: 127})) {
    assert.ok(batch.rowCount <= 127);
    assert.equal(batch.vectors[0].get(0), BigInt(count));
    count += batch.rowCount;
  }
  assert.equal(count, 8300);
  assert.ok(bytes < data.length / 2, 'column projection skips the large label column');
  const controller = new AbortController();
  controller.abort();
  const before = bytes;
  await assert.rejects(frame.toLocalIterator(controller.signal).next(), {name: 'AbortError'});
  assert.equal(bytes, before);
});

test('Parquet reports truncated range responses', async t => {
  const spark = session(t);
  spark.sparkContext.registerFileSystem('memory://bad', {
    async size() { return 100; },
    async *readRange() { yield new Uint8Array(1); },
  });
  await assert.rejects(spark.read.parquet('memory://bad/broken').collect(), /Incomplete Parquet/);
});

test('registered Parquet frames support grouped SQL and column-free scans', async t => {
  const spark = session(t);
  const data = writeParquet(schema, [
    {id: 1n, label: 'a'}, {id: 2n, label: 'a'}, {id: 3n, label: 'b'},
  ]);
  spark.sparkContext.registerFileSystem('memory://orders', {
    async size() { return data.length; },
    async *readRange(_path, start, end) { yield data.subarray(start, end); },
  });
  const frame = spark.read.parquet('memory://orders/data');
  assert.deepEqual(await frame.agg('COUNT(*) AS n').collect(), [[3n]]);
  await spark.registerDataFrameAsTable(frame, 'orders');
  assert.deepEqual(await spark.sql('SELECT label, COUNT(*) FROM orders GROUP BY label ORDER BY label').collect(),
    [['a', 2n], ['b', 1n]]);
});

test('Parquet preserves nested struct and list fields', async t => {
  const spark = session(t);
  const bytes = writeParquet([
    {name: 'data', type: {type: 'struct', fields: [{name: 'num', type: 'long'}]}},
    {name: 'items', type: {type: 'list', element: 'string'}},
  ], [{data: {num: 7n}, items: ['a', 'b']}]);
  spark.sparkContext.registerFileSystem('memory://nested', {
    async size() { return bytes.length; },
    async *readRange(_path, start, end) { yield bytes.subarray(start, end); },
  });
  assert.deepEqual(await spark.read.parquet('memory://nested/data').collect(), [[
    { kind: 'struct', fields: { num: 7n } }, { kind: 'list', elements: ['a', 'b'] },
  ]]);
});

test('Parquet directories sort files, ignore markers and resolve reordered columns by name', async t => {
  const spark = session(t);
  const dir = await mkdtemp(join(tmpdir(), 'spark-directory-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const folder = spark.read.format('parquet').load(dir);
  const a = join(dir, 'a.parquet');
  const b = join(dir, 'b.parquet');
  await assert.rejects(folder.count(), /No Parquet files/);
  await writeFile(b, writeParquet([...schema].reverse(), [{ id: 2n, label: 'b' }]));
  await writeFile(a, writeParquet(schema, [{ id: 1n, label: 'a' }]));
  await writeFile(join(dir, '_SUCCESS'), '');
  await writeFile(join(dir, '.hidden.parquet'), '');
  assert.equal(await folder.count(), 2n);
  assert.deepEqual(await folder.collect(), [[1n, 'a'], [2n, 'b']]);
  assert.deepEqual(await spark.read.parquet([b, a]).select('id').collect(), [[2n], [1n]]);
  await writeFile(b, writeParquet([{ name: 'id', type: 'int' }], [{ id: 2 }]));
  await assert.rejects(folder.collect(), /Incompatible Parquet schema/);
  assert.throws(() => spark.read.parquet([]), /empty/);
});

test('Parquet listings retain underscore partitions while skipping hidden files and staging folders', async t => {
  const spark = session(t);
  const files = new Map([
    ['/table/day=1/_region=east/part.parquet', writeParquet(schema, [{ id: 1n, label: 'east' }])],
    ['/table/day=2/_region=west/part.parquet', writeParquet(schema, [{ id: 2n, label: 'west' }])],
    ['/extra.parquet', writeParquet(schema, [{ id: 3n, label: 'extra' }])],
  ]);
  spark.sparkContext.registerFileSystem('memory://lake', {
    async list() {
      return [
        '/table/day=2/_region=west/part.parquet',
        '/table/_temporary/day=2/part.parquet',
        '/table/day=1/_region=east/part.parquet',
        '/table/day=1/_region=east/_old=1.parquet',
        '/table/day=1/.staging/part.parquet',
      ];
    },
    async size(path) { return files.get(path).length; },
    async *readRange(path, start, end) { yield files.get(path).subarray(start, end); },
  });
  const frame = spark.read.parquet(['memory://lake/extra.parquet', 'memory://lake/table/']);
  assert.equal(await frame.count(), 3n);
  assert.deepEqual(await frame.select('id').collect(), [[3n], [1n], [2n]]);
});

test('Parquet scans apply visibility below the requested directory', async t => {
  const spark = session(t);
  const bytes = writeParquet(schema, [{ id: 7n, label: 'snapshot' }]);
  spark.sparkContext.registerFileSystem('memory://lake', {
    async list(path) { return [path + '/part.parquet', path + '/_temporary/part.parquet']; },
    async size() { return bytes.length; },
    async *readRange(_path, start, end) { yield bytes.subarray(start, end); },
  });
  assert.deepEqual(await spark.read.parquet('memory://lake/_snapshots/run/').collect(), [[7n, 'snapshot']]);
});

test('Parquet directories order partition prefixes by full file path', async t => {
  const spark = session(t);
  const dir = await mkdtemp(join(tmpdir(), 'spark-directory-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  for (const [label, id] of [['east', 1n], ['east-west', 2n], ['east.1', 3n]]) {
    const folder = join(dir, 'region=' + label);
    await mkdir(folder);
    await writeFile(join(folder, 'part.parquet'), writeParquet(schema, [{ id, label }]));
  }
  const ids = spark.read.parquet(dir).select('id');
  assert.deepEqual(await ids.limit(1).collect(), [[2n]]);
  assert.deepEqual(await ids.collect(), [[2n], [3n], [1n]]);
});

test('Parquet workers read file payloads and return multiple bounded blocks in file order', async t => {
  const authToken = 'spark-parquet-storage-worker-1234';
  const files = new Map();
  const visits = [new Set(), new Set()];
  for (let i = 0; i < 4; i++) {
    const file = i === 0 ? '0.parquet' : '_region=' + i + '/part.parquet';
    files.set('/data/' + file, writeParquet(schema,
      Array.from({length: 500}, (_, j) => ({ id: BigInt(500 * i + j), label: 'z'.repeat(128) })),
      {compression: 'snappy'}));
  }
  const workers = await Promise.all(visits.map(seen => SparkWorkerServer.start({
    authToken, fileSystems: { 's3://lake': {
      read() { throw new Error('expected a worker range read'); },
      async *readRange(path, start, end) {
        seen.add(path);
        yield files.get(path).subarray(start, end);
      },
    } },
  })));
  t.after(() => Promise.all(workers.map(worker => worker.close())));
  const sc = new SparkContext(new SparkConf().setMaster('remote')
    .set('spark.memory.limit', '64k').setExecutors(workers.map(worker => worker.url), authToken));
  t.after(() => sc.stop());
  const driver = {
    async list() { return [...files.keys()].reverse().concat('/data/_SUCCESS'); },
    async size(path) { return files.get(path).length; },
    async *readRange(path, start, end) {
      const data = files.get(path);
      const footer = data.length - 8 - Buffer.from(data).readUInt32LE(data.length - 8);
      assert.ok(end <= 4 || start >= footer, 'driver should read only metadata');
      yield data.subarray(start, end);
    },
  };
  sc.registerFileSystem('s3://lake', driver, {workerReads: true});
  const frame = new SparkSession(sc).read.parquet('s3://lake/data/');
  assert.equal(await frame.count(), 2000n);
  assert.ok(visits.every(seen => !seen.size));
  const rows = await frame.collect();
  assert.deepEqual(rows.map(row => row[0]), Array.from({length: 2000}, (_, i) => BigInt(i)));
  assert.ok(rows.every(row => row[1] === 'z'.repeat(128)));
  assert.ok(visits.every(seen => seen.size > 0));
  assert.ok(workers.reduce((n, worker) => n + worker.completedTaskCount, 0) > 8);
});
