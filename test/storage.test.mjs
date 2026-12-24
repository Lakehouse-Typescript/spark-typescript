import assert from 'node:assert/strict';
import { mkdir, mkdtemp, readdir, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { crc32 } from 'node:zlib';

import {
  checkpointPartitionName, readCheckpointPartition, writeCheckpointPartition,
} from '../dist/checkpoint.js';
import { SparkConf } from '../dist/conf.js';
import { SparkKeyMap } from '../dist/key-map.js';
import { none, some } from '../dist/option.js';
import { ShuffleBlockStore, validateShuffleBlockAddress } from '../dist/shuffle-store.js';

async function temporaryDirectory(t) {
  const directory = await mkdtemp(join(tmpdir(), 'spark-storage-test-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  return directory;
}

async function collect(values) {
  const result = [];
  for await (const value of values) result.push(value);
  return result;
}

async function* items(...values) {
  yield* values;
}

test('configuration validates settings and clones them independently', () => {
  const conf = new SparkConf({
    appName: 'test', master: 'local[2]', defaultParallelism: 2,
    executorUrls: ['http://a', 'http://b'], executorToken: 'a'.repeat(16),
  });
  assert.equal(conf.get('spark.executor.urls'), 'http://a,http://b');
  assert.equal(conf.getInt('spark.default.parallelism', 1), 2);
  assert.equal(conf.getInt('missing', 3), 3);
  assert.equal(conf.get('missing', 'fallback'), 'fallback');
  assert.equal(conf.setAppName('next').setMaster('local[3]'), conf);
  assert.equal(conf.setExecutors(['http://c'], 'b'.repeat(16)), conf);
  const copy = conf.clone();
  assert.deepEqual(copy.getAll(), conf.getAll());
  copy.set('extra', 'value');
  assert.equal(conf.get('extra'), undefined);
  assert.throws(() => conf.setAppName(' '), /Application name/);
  assert.throws(() => conf.setMaster(' '), /Master URL/);
  assert.throws(() => conf.set(' ', 'value'), /Configuration key/);
  assert.throws(() => conf.setExecutors([], 'a'.repeat(16)), /non-empty URL/);
  assert.throws(() => conf.setExecutors([' '], 'a'.repeat(16)), /non-empty URL/);
  assert.throws(() => conf.setExecutors(['http://a'], 'short'), /auth token/);
  conf.set('bad', '1.5');
  assert.throws(() => conf.getInt('bad', 1), /safe integer/);
});

test('keyed state preserves insertion order and compares serializable keys', () => {
  const map = new SparkKeyMap();
  const fn = () => 1;
  const cyclic = {};
  cyclic.self = cyclic;
  map.set('a', 1).set({ id: 2 }, 2).set(fn, 3).set(cyclic, 4);
  map.set('a', 5).set({ id: 2 }, 6).set(fn, 7);
  assert.equal(map.size, 4);
  assert.equal(map.get({ id: 2 }), 6);
  assert.equal(map.get(fn), 7);
  assert.equal(map.has({ id: 3 }), false);
  assert.deepEqual([...map.values()], [5, 6, 7, 4]);
  assert.deepEqual([...map.keys()], ['a', { id: 2 }, fn, cyclic]);
  assert.deepEqual([...map.entries()], [...map]);
  assert.deepEqual(some(42), { _tag: 'Some', value: 42 });
  assert.deepEqual(none, { _tag: 'None' });
  assert(Object.isFrozen(some(null)) && Object.isFrozen(none));
});

test('checkpoint frames round trip across stream chunks and reject damaged data', async (t) => {
  const directory = await temporaryDirectory(t);
  const signal = new AbortController().signal;
  const context = { partitionId: 2, signal };
  const values = [null, 123n, 'x'.repeat(150_000), { key: 'value' }];
  const name = checkpointPartitionName(2, 3);
  assert.equal(name, 'part-00002');
  assert.equal(checkpointPartitionName(2, 100_001), 'part-000002');
  await writeCheckpointPartition(directory, 3, context, items(...values));
  assert.deepEqual(await collect(readCheckpointPartition(directory, 3, 2, signal)), values);
  await writeCheckpointPartition(directory, 3, context, items('replacement'));
  assert.deepEqual(await collect(readCheckpointPartition(directory, 3, 2, signal)), ['replacement']);

  const path = join(directory, name);
  const oneRowFooter = (await readFile(path)).subarray(-16);
  await writeCheckpointPartition(directory, 3, context, items('first', 'second'));
  const saved = await readFile(path);
  const [signatureBytes, headerBytes, footerBytes] = [8, 8, 16];
  const firstRowBytes = headerBytes + saved.readUInt32BE(signatureBytes);
  const flipped = Buffer.from(saved);
  flipped[signatureBytes + headerBytes + 3] ^= 0x10;
  const invalid = Buffer.from([255]);
  const invalidHeader = Buffer.alloc(headerBytes);
  invalidHeader.writeUInt32BE(1, 0);
  invalidHeader.writeUInt32BE(crc32(invalid), 4);
  for (const [bytes, message] of [
    [Buffer.alloc(0), /is incomplete/],
    [saved.subarray(0, 4), /is incomplete/],
    [saved.subarray(0, signatureBytes + 2), /is incomplete/],
    [saved.subarray(0, saved.length - 1), /is incomplete/],
    [saved.subarray(0, saved.length - footerBytes), /is incomplete/],
    [Buffer.from([0, 0, 0, 1, 255, 0, 0, 0, 0]), /not a checkpoint file/],
    [flipped, /damaged row/],
    [Buffer.concat([saved.subarray(0, signatureBytes), saved.subarray(signatureBytes + firstRowBytes)]),
      /missing rows/],
    [Buffer.concat([saved, Buffer.from([0])]), /data after its end/],
    [Buffer.concat([saved.subarray(0, signatureBytes), invalidHeader, invalid, oneRowFooter]),
      /invalid value/],
  ]) {
    await writeFile(path, bytes);
    await assert.rejects(collect(readCheckpointPartition(directory, 3, 2, signal)), message);
  }
  const aborted = AbortSignal.abort(new Error('cancelled'));
  await assert.rejects(collect(readCheckpointPartition(directory, 3, 2, aborted)), /cancelled/);
  await assert.rejects(
    writeCheckpointPartition(directory, 3, { partitionId: 2, signal: aborted }, items('x')),
    /cancelled/,
  );
  assert.deepEqual(await readdir(directory), [name]);
});

test('shuffle blocks are scoped, replaced, validated and cleaned up', async (t) => {
  const directory = await temporaryDirectory(t);
  await assert.rejects(ShuffleBlockStore.create(' '), /non-empty path/);
  const store = await ShuffleBlockStore.create(directory);
  t.after(() => store.close());
  const address = {
    contextId: 'context', shuffleId: 'shuffle', mapPartitionId: 1,
    attemptNumber: 2, reducePartitionId: 3,
  };
  assert.equal(await store.read(address), undefined);
  validateShuffleBlockAddress(address);
  for (const invalid of [
    null, 'address', { ...address, contextId: '../bad' },
    { ...address, shuffleId: '' }, { ...address, mapPartitionId: -1 },
    { ...address, attemptNumber: 1.5 }, { ...address, reducePartitionId: NaN },
  ]) {
    assert.throws(() => validateShuffleBlockAddress(invalid));
  }
  await store.write(address, Buffer.from('first'));
  await store.write(address, Buffer.from('second'));
  assert.equal((await store.read(address)).toString(), 'second');
  await assert.rejects(store.deleteShuffle('../bad', 'shuffle'));
  await store.deleteShuffle('context', 'shuffle');
  assert.equal(await store.read(address), undefined);

  const [root] = await readdir(directory);
  const blocked = join(directory, root, 'context', 'shuffle', '1', '2', '3.block');
  await mkdir(blocked, { recursive: true });
  await assert.rejects(store.write(address, Buffer.from('blocked')));
  await assert.rejects(store.read(address));
  assert.deepEqual(await readdir(join(directory, root, 'context', 'shuffle', '1', '2')), ['3.block']);
  await store.close();
  await store.close();
  await assert.rejects(store.read(address), /closed/);
});
