import assert from 'node:assert/strict';
import { mkdir, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { ShuffleBlockStore } from '../dist/shuffle-store.js';
import { createOwnedTemporaryDirectory } from '../dist/temp-directory.js';

async function collect(values) {
  const result = [];
  for await (const value of values) result.push(value);
  return result;
}

test('shuffle slices validate frames and clean up failed writes', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-shuffle-frames-'));
  const store = await ShuffleBlockStore.create(directory);
  t.after(async () => { await store.close(); await rm(directory, { recursive: true, force: true }); });
  const address = { contextId: 'c', shuffleId: 's', mapPartitionId: 0,
    attemptNumber: 0, reducePartitionId: 0, chunkIndex: 1 };
  assert.equal(await store.readPart(address, 0, 1), undefined);
  assert.deepEqual(await store.readPart(address, 0, 0), Buffer.alloc(0));
  await assert.rejects(store.readPart(address, -1, 1), /bounds/);
  await assert.rejects(collect(store.readFramedParts(address, 0, -1)), /bounds/);
  assert.deepEqual(await collect(store.readFramedParts(address, 0, 0)), []);
  assert.deepEqual(await store.writeParts(address, []), []);
  await assert.rejects(store.writeParts(address, [Buffer.from('a'), 'bad']), /byte arrays/);
  class OversizedPart extends Uint8Array {
    get byteLength() { return Number.MAX_SAFE_INTEGER + 1; }
  }
  await assert.rejects(store.writeParts(address, [new OversizedPart(1)]), /safe byte range/);
  const framed = Buffer.from([0, 0, 0, 2, 65, 66, 0, 0, 0, 1, 67]);
  await store.write(address, framed);
  assert.deepEqual(await collect(store.readFramedParts(address, 0, framed.length)),
    [Buffer.from('AB'), Buffer.from('C')]);
  assert.deepEqual(await store.readPart(address, 4, 2), Buffer.from('AB'));
  await assert.rejects(store.readPart(address, 0, framed.length + 1), /truncated/);
  await assert.rejects(collect(store.readFramedParts(address, 0, 3)), /header is truncated/);
  await assert.rejects(collect(store.readFramedParts(address, 0, 5)), /exceeds its slice/);
  await store.write(address, Buffer.from([0, 0]));
  await assert.rejects(collect(store.readFramedParts(address, 0, 4)), /frame is truncated/);
  await store.deleteContext('c');
  assert.equal(await store.read(address), undefined);
  await assert.rejects(store.deleteContext('../c'), /invalid/);
});

test('temporary directory cleanup respects ownership markers', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-owned-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const prefix = 'spark-typescript-cache-';
  for (const [suffix, marker] of [
    ['missing', undefined], ['invalid', 'not json'],
    ['other', JSON.stringify({ version: 9, pid: 1 })],
    ['live', JSON.stringify({ version: 1, pid: process.pid })],
    ['dead', JSON.stringify({ version: 1, pid: 2147483647 })],
  ]) {
    const path = join(directory, prefix + suffix);
    await mkdir(path);
    if (marker !== undefined) await writeFile(join(path, '.owner.json'), marker);
  }
  await assert.rejects(createOwnedTemporaryDirectory(' ', prefix), /non-empty path/);
  const created = await createOwnedTemporaryDirectory(directory, prefix);
  const entries = await readdir(directory);
  assert(entries.includes(prefix + 'missing'));
  assert(entries.includes(prefix + 'invalid'));
  assert(entries.includes(prefix + 'other'));
  assert(entries.includes(prefix + 'live'));
  assert(!entries.includes(prefix + 'dead'));
  assert(entries.some((name) => created.endsWith(name)));
});
