import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm, unlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable } from 'node:stream';
import { pathToFileURL } from 'node:url';
import { gzipSync } from 'node:zlib';
import test from 'node:test';
import { SparkConf, SparkContext, SparkWorkerServer, hdfsFileSystem, s3FileSystem } from '../dist/index.js';

async function setup(t) {
  const root = await mkdtemp(join(tmpdir(), 'spark-storage-'));
  const scratch = join(root, 'scratch');
  const sc = new SparkContext(new SparkConf({ master: 'local[2]' }).set('spark.local.dir', scratch));
  t.after(async () => {
    await sc.stop();
    await rm(root, { recursive: true, force: true });
  });
  return { sc, root, scratch };
}

test('file URLs preserve local reads, outputs and reopening complete checkpoints', async t => {
  const { sc, root } = await setup(t);
  const url = pathToFileURL(join(root, 'a b')).href;
  await sc.parallelize(['first', 'second'], 2).saveAsTextFile(url);
  assert.deepEqual(await sc.textFile(url).collect(), ['first', 'second']);
  sc.setCheckpointDir(pathToFileURL(root).href);
  const rdd = sc.parallelize([1n, 2n], 2);
  rdd.checkpoint();
  await rdd.count();
  const path = rdd.getCheckpointFile();
  assert.deepEqual(await (await sc.checkpointFile(pathToFileURL(path).href)).collect(), [1n, 2n]);
  await unlink(join(path, 'part-00001'));
  await assert.rejects(sc.checkpointFile(path), /Incomplete/);
  await writeFile(join(path, '_SUCCESS'), '');
  await assert.rejects(sc.checkpointFile(path), /incompatible/);
  const empty = sc.emptyRDD();
  empty.checkpoint();
  await empty.count();
  assert.deepEqual(await (await sc.checkpointFile(empty.getCheckpointFile())).collect(), []);
});

test('unregistered and malformed remote URIs fail before any local access', async t => {
  const { sc } = await setup(t);
  assert.throws(() => sc.textFile('hdfs://cluster/path'), /Register/);
  assert.throws(() => sc.textFile('s3:/bucket/key'), /authority/);
  assert.throws(() => sc.binaryFiles('s3://bucket/../other'), /traversal/);
  assert.throws(() => sc.setCheckpointDir('s3://bucket/checkpoints'), /Register/);
  await assert.rejects(sc.parallelize([1]).saveAsTextFile('s3a://bucket/output'), /Register/);
});

test('S3 listing follows pagination, skips hidden objects and preserves codecs and URIs', async t => {
  const { sc, scratch } = await setup(t);
  const objects = new Map([['data/b', Buffer.from('two\n')], ['data/a.gz', gzipSync('one\n')]]);
  const client = {
    async listObjectsV2({ ContinuationToken }) {
      return ContinuationToken ? { Contents: [{ Key: 'data/a.gz' }, { Key: 'data/_SUCCESS' }] }
        : { Contents: [{ Key: 'data/b' }, { Key: 'data/.tmp/part' }, { Key: 'database/x' }],
          IsTruncated: true, NextContinuationToken: 'next' };
    },
    async getObject({ Key }) { return { Body: Readable.from([objects.get(Key)]) }; },
  };
  sc.registerFileSystem('s3://bucket', s3FileSystem(client, 'bucket'));
  assert.deepEqual(await sc.wholeTextFiles('s3a://bucket/data').collect(),
    [['s3a://bucket/data/a.gz', 'one\n'], ['s3a://bucket/data/b', 'two\n']]);
  assert.deepEqual(await sc.textFile('s3://bucket/data').collect(), ['one', 'two']);
  client.getObject = async () => { throw new Error('download interrupted'); };
  await assert.rejects(sc.textFile('s3://bucket/data').collect(), /download interrupted/);
  assert.deepEqual(await readdir(scratch), []);
});

test('S3 and HDFS listings can include partition directories without exposing hidden files', async () => {
  const paths = [
    '/data/day=1/_region=east/part.parquet', '/data/day=1/_region=east/_old=1.parquet',
    '/data/day=1/.pending=1/part.parquet', '/data/_temporary/_region=east/part.parquet',
    '/data/part.parquet', '/data/_SUCCESS',
  ];
  const s3 = s3FileSystem({
    async listObjectsV2() { return { Contents: paths.map(path => ({ Key: path.slice(1) })) }; },
  }, 'lake');
  class Path {
    constructor(name) { this.name = name; }
  }
  const status = path => ({
    isFile: () => paths.includes(path),
    isDirectory: () => !paths.includes(path),
    getPath: () => ({ getName: () => path.split('/').at(-1) }),
  });
  const hdfs = hdfsFileSystem({
    async getFileStatus(path) { return status(path.name); },
    async listStatus(path) {
      const prefix = path.name + '/';
      const children = paths.filter(name => name.startsWith(prefix))
        .map(name => prefix + name.slice(prefix.length).split('/')[0]);
      return [...new Set(children)].map(status);
    },
  }, Path);
  const { signal } = new AbortController();
  for (const fs of [s3, hdfs]) {
    assert.deepEqual(await fs.list('/data', signal), ['/data/part.parquet']);
    const listed = await fs.list('/data', signal, { includePartitionDirectories: true });
    assert.deepEqual(listed.sort(), ['/data/day=1/_region=east/part.parquet', '/data/part.parquet']);
  }
});

test('S3 leaves uncertain uploads hidden and rolls back definite failures', async t => {
  const { sc, scratch } = await setup(t);
  const keys = new Set();
  let ambiguous = false;
  const client = {
    async listObjectsV2() { return { Contents: [...keys].map(Key => ({ Key })) }; },
    async putObject({ Key, Body, IfNoneMatch }) {
      assert.equal(IfNoneMatch, '*');
      for await (const chunk of Body) void chunk;
      if (Key.endsWith('00001')) {
        if (ambiguous) keys.add(Key);
        throw new Error('upload interrupted');
      }
      keys.add(Key);
    },
    async deleteObject({ Key }) { keys.delete(Key); },
  };
  sc.registerFileSystem('s3://bucket', s3FileSystem(client, 'bucket'));
  const rdd = sc.parallelize(['x', 'y'], 2);
  await assert.rejects(rdd.saveAsTextFile('s3://bucket/data'), /upload interrupted/);
  assert.equal(keys.size, 0);
  ambiguous = true;
  await assert.rejects(rdd.saveAsTextFile('s3://bucket/data'), /upload interrupted/);
  assert.ok(keys.has('data/_SPARK_WRITING'));
  assert.ok(!keys.has('data/_SUCCESS'));
  await assert.rejects(sc.textFile('s3://bucket/data').collect(), /incomplete/);
  assert.deepEqual(await readdir(scratch), []);
});

test('worker storage reads sorted files once across nested plans and closes streams on failure', async t => {
  const authToken = 'storage-test-local-worker';
  const files = new Map([
    ['/data/b.gz', gzipSync('c\rd\n')],
    ['/data/a', Buffer.from('\uFEFFa\r\n🦦\nb')],
  ]);
  let opened = 0;
  let closed = 0;
  let listed = 0;
  const reader = {
    async *read(path) {
      opened++;
      try {
        for (const byte of files.get(path)) yield Uint8Array.of(byte);
        if (path === '/bad') throw new Error('storage read interrupted');
      } finally { closed++; }
    },
  };
  const worker = await SparkWorkerServer.start({ authToken, fileSystems: { 's3://lake': reader } });
  const driver = {
    async list(path) { listed++; return path === '/data' ? [...files.keys()] : [path]; },
    read() { throw new Error('unexpected driver read'); },
  };
  const sc = new SparkContext(new SparkConf().setMaster('remote').setExecutors([worker.url], authToken))
    .registerFileSystem('s3://lake', driver, { workerReads: true })
    .registerFileSystem('s3://missing', driver, { workerReads: true });
  t.after(async () => { await sc.stop(); await worker.close(); });
  const input = sc.textFile('s3a://lake/data', 4);
  assert.equal(listed, 0);
  assert.deepEqual(await input.coalesce(1).collect(), ['a', '🦦', 'b', 'c', 'd']);
  assert.equal(listed, 1);
  assert.equal(opened, 2);
  assert.equal(closed, 2);
  await assert.rejects(sc.textFile('s3://missing/data/a', 1).collect(), /Register a worker reader/);
  files.set('/bad', Buffer.from('partial\n'));
  await assert.rejects(sc.textFile('s3://lake/bad', 1).collect(), /storage read interrupted/);
  assert.equal(closed, opened);
  assert.deepEqual(await sc.wholeTextFiles('s3://lake/data/b.gz', 1).collect(), [['s3://lake/data/b.gz', 'c\rd\n']]);
});

test('cancelling a direct read aborts the worker storage stream', { timeout: 10000 }, async t => {
  const authToken = 'worker-stream-cancel-test';
  const started = Promise.withResolvers();
  const closed = Promise.withResolvers();
  const reader = {
    async *read(path, signal) {
      try {
        started.resolve();
        await new Promise(resolve => signal.addEventListener('abort', resolve, { once: true }));
        signal.throwIfAborted();
      } finally { closed.resolve(); }
    },
  };
  const worker = await SparkWorkerServer.start({ authToken, fileSystems: { 'hdfs://node': reader } });
  const sc = new SparkContext(new SparkConf().setMaster('remote').setExecutors([worker.url], authToken))
    .registerFileSystem('hdfs://node', { async list() { return ['/file']; } }, { workerReads: true });
  t.after(async () => { await sc.stop(); await worker.close(); });
  const controller = new AbortController();
  const result = sc.textFile('hdfs://node/file', 1).collect({ signal: controller.signal });
  await started.promise;
  controller.abort();
  await assert.rejects(result);
  await closed.promise;
});

test('each line belongs to exactly one byte range at every possible split', async () => {
  const { readWorkerFiles } = await import('../dist/file-input.js');
  const bytes = Buffer.from('\uFEFFa\r\n🦦\r中\n\n\r\n\uFEFFlast');
  const signal = new AbortController().signal;
  async function* read(_uri, [start, end]) {
    for (let i = start; i < end; i++) yield bytes.subarray(i, i + 1);
  }
  const split = (start, end) => readWorkerFiles(['s3://lake/data'], 'lines', read, signal,
    { start, end, size: bytes.length });
  for (let i = 1; i < bytes.length; i++) {
    const rows = [...await Array.fromAsync(split(0, i)), ...await Array.fromAsync(split(i, bytes.length))];
    assert.deepEqual(rows, ['a', '🦦', '中', '', '', '\uFEFFlast'], 'split at byte ' + i);
  }
});

test('S3 streams full parts before finish and keeps small and empty writes on PUT', async () => {
  const size = 8 * 1024 * 1024;
  const events = [];
  const client = {
    async putObject({ Body, ContentLength, IfNoneMatch }) {
      assert.equal(Body.length, ContentLength);
      assert.equal(IfNoneMatch, '*');
      events.push(['put', ContentLength]);
    },
    async createMultipartUpload() { return { UploadId: 'test' }; },
    async uploadPart({ PartNumber, Body }) {
      events.push(['part', PartNumber, Body.length, Body[0], Body.at(-1)]);
      return { ETag: 'part-' + PartNumber };
    },
    async completeMultipartUpload({ MultipartUpload, IfNoneMatch }) {
      assert.equal(IfNoneMatch, '*');
      events.push(['finish', MultipartUpload.Parts.map(p => p.ETag)]);
    },
    async abortMultipartUpload({ UploadId }) { events.push(['abort', UploadId]); },
  };
  const fs = s3FileSystem(client, 'lake');
  const open = () => fs.openStage('/part', new AbortController().signal);
  await (await open()).finish();
  const small = await open();
  await small.write(Buffer.from('abc'));
  await small.finish();
  const large = await open();
  await large.write(Buffer.alloc(size - 1, 1));
  await large.write(Buffer.from([2, 3]));
  assert.deepEqual(events, [['put', 0], ['put', 3], ['part', 1, size, 1, 2]]);
  await large.finish();
  assert.deepEqual(events.slice(3), [['part', 2, 1, 3, 3], ['finish', ['part-1', 'part-2']]]);
  const exact = await open();
  await exact.write(Buffer.alloc(size));
  await exact.finish();
  assert.deepEqual(events.at(-1), ['finish', ['part-1']]);
  const failed = await open();
  client.uploadPart = async () => ({});
  await assert.rejects(failed.write(Buffer.alloc(size)), /ETag/);
  await failed.abort();
  assert.deepEqual(events.at(-1), ['abort', 'test']);
});

test('multipart growth preserves small writes and respects the configured cap', async () => {
  const { targetPartBytes } = await import('../dist/s3-multipart.js');
  const mib = 1024 ** 2;
  const schedule = Array.from({ length: 10000 }, (_, i) => targetPartBytes(i, 128 * mib) / mib);
  assert.deepEqual([0, 511, 512, 1024, 1536, 2048, 9999].map(i => schedule[i]),
    [8, 8, 16, 32, 64, 128, 128]);
  assert.equal(schedule.reduce((a, b) => a + b) / 1024, 1054);
  assert.equal(targetPartBytes(1024, 20 * mib), 20 * mib);
  for (const maxPartMiB of [0, 7, 8.5, 1025, NaN]) {
    assert.throws(() => s3FileSystem({}, 'lake', { maxPartMiB }), /maxPartMiB/);
  }
});

test('seekable frames preserve UTF-8 and long records crossing multiple frame boundaries', async () => {
  const { writeSeekable, seekTable } = await import('../dist/seekable-zstd.js');
  const { readWorkerFiles } = await import('../dist/file-input.js');
  const signal = new AbortController().signal;
  const bytes = [];
  const input = ['a'.repeat(1024 ** 2 - 1) + '🦦' + 'b'.repeat(1024 ** 2 + 10), 'last'];
  await writeSeekable(Readable.from([input.join('\r\n')]), async chunk => bytes.push(chunk), signal);
  const data = Buffer.concat(bytes);
  const fs = { async *readRange(path, start, end) { yield data.subarray(start, end); } };
  const table = await seekTable(fs, '/a.zst', data.length, signal);
  const rows = [];
  for (let i = 0; i < 3; i++) {
    const start = Math.floor(i * table.size / 3);
    const end = Math.floor((i + 1) * table.size / 3);
    const range = { start, end, size: table.size, frame: table.range(start, end) };
    for await (const row of readWorkerFiles(['s3://lake/a.zst'], 'lines',
      (path, [a, b]) => fs.readRange(path, a, b), signal, range)) rows.push(row);
  }
  assert.equal(rows.length, 2);
  assert.ok(rows.every((row, i) => row === input[i]));
  data[data.length - 5] = 4;
  await assert.rejects(seekTable(fs, '/a.zst', data.length, signal), /seek footer/);
});
