import { writeSeekable } from '../dist/seekable-zstd.js';
import { gzipSync, deflateSync, zstdCompressSync } from 'node:zlib';
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdtemp, rm, readdir } from 'node:fs/promises';
import { createServer } from 'node:http';
import { createRequire } from 'node:module';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { SparkConf, SparkContext, SparkWorkerServer, s3FileSystem, hdfsFileSystem } from '../dist/index.js';
import { createS3RequestHandler, createStaticAuthenticator, FileObjectStore } from '../../s3-platform/dist/index.js';
import { HdfsConfiguration } from '../../hadoop-typescript/dist/common/config/index.js';
import { HadoopUri, Path } from '../../hadoop-typescript/dist/common/fs/index.js';
import { HdfsFileSystem, HdfsDataNodeServer, HdfsNameNodeServer } from '../../hadoop-typescript/dist/hdfs/index.js';

const { S3 } = createRequire(new URL('../../s3-platform/package.json', import.meta.url))('@aws-sdk/client-s3');

async function exercise(root, fs, directory) {
  const scratch = join(directory, 'scratch');
  const context = () => new SparkContext(new SparkConf({ master: 'local[2]' })
    .set('spark.local.dir', scratch)).registerFileSystem(root, fs);
  const sc = context();
  const path = root + '/nested/output';
  let checkpoint;
  const many = Array.from({ length: 12000 }, (_, i) => i + '-Hà Nội 🦦');
  const rows = ['first', 'Hà Nội 🦦', 'last'];
  try {
    await sc.parallelize(rows, 2).saveAsTextFile(path);
    assert.deepEqual(await sc.textFile(path, 4).collect(), rows);
    await assert.rejects(sc.parallelize(['overwrite']).saveAsTextFile(path));
    const race = root + '/race';
    const results = await Promise.allSettled(['a', 'b'].map(value =>
      sc.parallelize([value, value], 2).saveAsTextFile(race)));
    assert.equal(results.filter(result => result.status === 'fulfilled').length, 1);
    const winner = results[0].status === 'fulfilled' ? 'a' : 'b';
    assert.deepEqual(await sc.textFile(race).collect(), [winner, winner]);
    const whole = await sc.wholeTextFiles(path).collect();
    assert.equal(whole.length, 2);
    assert.equal(whole.map(pair => pair[1]).join(''), rows.join('\n') + '\n');
    const files = await sc.binaryFiles(path).collect();
    for (const [i, [name, bytes]] of files.entries()) {
      assert.equal(name, path + '/part-0000' + i);
      assert.equal(Buffer.from(bytes).toString(), whole[i][1]);
      assert.deepEqual(await sc.wholeTextFiles(name).collect(), [whole[i]]);
    }
    if (root.startsWith('s3:')) assert.deepEqual(await sc.textFile(path.replace('s3:', 's3a:')).collect(), rows);
    const large = '中'.repeat(100000);
    await sc.parallelize([large], 1).saveAsTextFile(root + '/large');
    assert.equal((await sc.textFile(root + '/large', 3).collect())[0] === large, true);
    await sc.parallelize(many, 1).saveAsTextFile(root + '/many');
    sc.setCheckpointDir(root + '/state');
    let calls = 0;
    const rdd = sc.parallelize([1n, 2n], 3).map(n => { calls++; return { n }; });
    rdd.checkpoint();
    const expected = [{ n: 1n }, { n: 2n }];
    assert.deepEqual(await rdd.collect(), expected);
    checkpoint = rdd.getCheckpointFile();
    const initial = calls;
    assert.ok(rdd.getCheckpointFile().startsWith(root + '/state/rdd-'));
    assert.deepEqual(await rdd.collect(), expected);
    assert.equal(calls, initial);
  } finally { await sc.stop(); }
  const next = context();
  try {
    assert.deepEqual(await next.textFile(path).collect(), rows);
    const restored = await next.checkpointFile(checkpoint);
    assert.deepEqual(await restored.collect(), [{ n: 1n }, { n: 2n }]);
    await assert.rejects(next.checkpointFile(path), /checkpoint/);
  }
  finally { await next.stop(); }
  const token = 'local-storage-worker-token';
  const readers = new Set();
  const writers = new Set();
  let uploads = 0;
  let failUpload = false;
  let stagedBytes = 0;
  const attempts = new Set();
  let loseReply = false;
  const workers = await Promise.all([0, 1].map(index => SparkWorkerServer.start({
    authToken: token, maxRequestBytes: 32 * 1024, maxResponseBytes: 32 * 1024,
    fileWriters: { [root]: {
      async openStage(...args) {
        writers.add(index);
        uploads++;
        attempts.add(args[0]);
        const writer = await fs.openStage(...args);
        let written = 0;
        return {
          ...writer,
          async write(bytes) {
            await writer.write(bytes);
            written += bytes.length;
            if (failUpload && written >= 8 * 1024 ** 2) throw new Error('injected stream failure');
          },
          async finish() {
            await writer.finish();
            stagedBytes = written;
            if (loseReply) {
              loseReply = false;
              throw new Error('lost upload acknowledgement');
            }
          },
        };
      },
    } },
    fileSystems: { [root]: {
      ...fs,
      readRange(...args) {
        readers.add(index);
        return fs.readRange(...args);
      },
    } },
  })));
  const remote = new SparkContext(new SparkConf().setMaster('remote')
    .setExecutors(workers.map(worker => worker.url), token).set('spark.task.maxFailures', '2')
    .set('spark.local.dir', scratch)).registerFileSystem(root, {
      ...fs,
      publish() { throw new Error('Unexpected driver upload'); },
      read(name, signal) {
        if (name.endsWith('/_SUCCESS')) return fs.read(name, signal);
        throw new Error('Unexpected driver read of ' + name);
      },
    }, { workerReads: true, workerWrites: true });
  try {
    assert.deepEqual(await remote.textFile(root + '/large', 3).map(remote.task(row => row.length)).collect(), [100000]);
    assert.equal(readers.size, 2);
    await remote.textFile(root + '/large', 3).saveAsTextFile(root + '/direct');
    assert.equal(uploads, 3);
    assert.equal(writers.size, 2);
    loseReply = true;
    await remote.parallelize(rows, 2).saveAsTextFile(root + '/retried', {
      stringify: remote.task(row => 'row=' + row),
    });
    assert.equal(uploads, 6);
    assert.deepEqual(await remote.textFile(root + '/retried').collect(), rows.map(row => 'row=' + row));
    remote.setCheckpointDir(root + '/worker-state');
    const data = remote.textFile(root + '/large', 3);
    data.checkpoint();
    assert.equal(await data.count(), 1n);
    const reopened = await remote.checkpointFile(data.getCheckpointFile());
    assert.deepEqual(await reopened.map(remote.task(row => row.length)).collect(), [100000]);
    assert.deepEqual(await remote.textFile(root + '/direct', 3).map(remote.task(row => row.length)).collect(), [100000]);
    await assert.rejects(remote.parallelize(['overwrite']).saveAsTextFile(root + '/direct'));
    const multiline = remote.textFile(root + '/many/part-00000', 16);
    const counts = await multiline.mapPartitions(remote.task(async function* (rows) {
      let n = 0;
      for await (const row of rows) n++;
      yield n;
    })).collect();
    assert.equal(counts.length, 16);
    assert.ok(counts.every(count => count > 0));
    await multiline.saveAsTextFile(root + '/many-copy');
    const verify = context();
    try {
      assert.deepEqual(await verify.textFile(root + '/many-copy').collect(), many);
    } finally { await verify.stop(); }
    const big = remote.range(0, 9000, 1, 1).map(remote.task(i => String(i).padEnd(1024, 'x')));
    await big.saveAsTextFile(root + '/big');
    assert.equal(await remote.textFile(root + '/big', 4).count(), 9000n);
    failUpload = true;
    await assert.rejects(big.saveAsTextFile(root + '/broken'), /injected stream failure/);
    failUpload = false;
    const signal = new AbortController().signal;
    await assert.rejects(fs.list('/broken', signal));
    for (const [extension, compress] of [['gz', gzipSync], ['deflate', deflateSync], ['zst', zstdCompressSync]]) {
      const file = '/input/data.' + extension;
      const writer = await fs.openStage(file, signal);
      const expected = many.slice(0, 1500);
      await writer.write(compress(Buffer.from('\uFEFF' + expected.join('\r\n'))));
      await writer.finish();
      readers.clear();
      const before = uploads;
      const chunks = await remote.textFile(root + file, 8).collectPartitions();
      assert.equal(uploads - before, 1);
      assert.ok(stagedBytes < Buffer.byteLength(expected.join('\r\n')) / 2);
      assert.equal(readers.size, 2);
      assert.ok(chunks.every(chunk => chunk.length > 0));
      assert.deepEqual(chunks.flat(), expected);
    }
    const indexed = '/input/seekable.zst';
    const out = await fs.openStage(indexed, signal);
    const sample = many.map(row => row.padEnd(300, 'x'));
    await writeSeekable((async function* () {
      for (const row of sample) yield row + '\r\n';
    })(), bytes => out.write(bytes), signal);
    await out.finish();
    const previous = uploads;
    readers.clear();
    const readOnly = new SparkContext(new SparkConf().setMaster('remote')
      .setExecutors(workers.map(worker => worker.url), token))
      .registerFileSystem(root, fs, { workerReads: true });
    try {
      const groups = await readOnly.textFile(root + indexed, 7).map(readOnly.task(row => {
        const id = Number(row.split('-')[0]);
        if (row !== (id + '-Hà Nội 🦦').padEnd(300, 'x')) throw new Error('bad row');
        return id;
      })).collectPartitions();
      assert.deepEqual(groups.flat(), sample.map((_, i) => i));
      assert.ok(groups.every(group => group.length > 0));
    } finally { await readOnly.stop(); }
    assert.equal(uploads, previous);
    assert.equal(readers.size, 2);
    for (const attempt of attempts) {
      await assert.rejects(fs.size(attempt, signal));
      await assert.rejects(fs.list(attempt.slice(0, attempt.lastIndexOf('/')), signal));
    }
    const alias = path.replace('s3:', 's3a:');
    assert.deepEqual(await remote.wholeTextFiles(alias, 3).values().collect(), ['first\n', 'Hà Nội 🦦\nlast\n']);
    const binary = await remote.binaryFiles(path, 2).collect();
    assert.equal(binary.map(([, bytes]) => Buffer.from(bytes).toString()).join(''), rows.join('\n') + '\n');
    const upper = remote.textFile(path, 2).map(remote.task(value => value.toUpperCase()));
    await upper.saveAsTextFile(root + '/worker-output');
    assert.deepEqual(await remote.textFile(root + '/worker-output').collect(), rows.map(row => row.toUpperCase()));
    const restored = await remote.checkpointFile(checkpoint);
    assert.deepEqual(await restored.collect(), [{ n: 1n }, { n: 2n }]);
    assert.deepEqual(await restored.map(remote.task(row => row.n + 1n)).collect(), [2n, 3n]);
  } finally {
    await remote.stop();
    await Promise.all(workers.map(worker => worker.close()));
  }
  assert.deepEqual(await readdir(scratch), []);
}

test('Spark with S3 Platform', async t => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-s3-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const credentials = { accessKeyId: 'spark-test', secretAccessKey: 'spark-local-test-secret' };
  const store = await FileObjectStore.open({ directory: join(directory, 'data') });
  const auth = createStaticAuthenticator([{ ...credentials, grants: [{ bucket: '*', actions: ['*'] }] }]);
  const handler = createS3RequestHandler({ store, region: 'us-east-1', resolveCredential: auth.resolveCredential,
    authorize: auth.authorize });
  const server = createServer(handler).listen(0, '127.0.0.1');
  await once(server, 'listening');
  const client = new S3({ endpoint: 'http://127.0.0.1:' + server.address().port,
    credentials, region: 'us-east-1', forcePathStyle: true, maxAttempts: 1 });
  try {
    await client.createBucket({ Bucket: 'spark-test' });
    const calls = new Map();
    for (const method of ['uploadPart', 'uploadPartCopy', 'abortMultipartUpload', 'completeMultipartUpload']) {
      const original = client[method].bind(client);
      client[method] = (...args) => {
        calls.set(method, (calls.get(method) ?? 0) + 1);
        return original(...args);
      };
    }
    await exercise('s3://spark-test', s3FileSystem(client, 'spark-test'), directory);
    assert.ok(calls.get('uploadPart') >= 2 && calls.get('uploadPartCopy') >= 2);
    assert.ok(calls.get('abortMultipartUpload') >= 1 && calls.get('completeMultipartUpload') >= 2);
    assert.equal((await client.listMultipartUploads({ Bucket: 'spark-test' })).Uploads?.length ?? 0, 0);
  } finally {
    client.destroy();
    await new Promise(resolve => server.close(resolve));
    await handler.waitForIdle();
    await store.close();
  }
});

test('Spark with HDFS', async t => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-hdfs-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const config = new HdfsConfiguration();
  config.set('user.name', userInfo().username);
  config.set('dfs.replication', '1');
  config.set('dfs.namenode.safemode.threshold-pct', '0');
  config.set('dfs.namenode.safemode.extension', '0');
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(directory, 'nn'), blockPoolId: 'BP-spark',
    host: '127.0.0.1', port: 0, configuration: config });
  await nn.listen();
  const port = nn.getAddress().port;
  const dn = new HdfsDataNodeServer({ dataDirectory: join(directory, 'dn'), blockPoolId: 'BP-spark',
    configuration: config, nameNode: { host: '127.0.0.1', port, heartbeatIntervalMs: 100 } });
  const authority = '127.0.0.1:' + port;
  const fs = new HdfsFileSystem(config, new HadoopUri('hdfs', authority, '/'));
  try {
    await dn.listen();
    await exercise('hdfs://' + authority, hdfsFileSystem(fs, Path), directory);
  } finally { await fs.close(); await dn.close(); await nn.close(); }
});
