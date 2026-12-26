import assert from 'node:assert/strict';
import test from 'node:test';
import { deserialize, serialize } from 'node:v8';
import { runInNewContext } from 'node:vm';
import { defaultPartition, SparkConf, SparkContext } from '../dist/index.js';
import * as catalog from '../dist/error-catalog.js';
import { SparkKeyMap } from '../dist/key-map.js';
import { compareValues, sortValues } from '../dist/ordering.js';
import { copyShuffleValue } from '../dist/shuffle-value.js';
import { structuralKey } from '../dist/structural-key.js';

test('numeric keys keep their partition hashes across number and bigint writes', () => {
  // Using 2^32 partitions exposes every bit of the hash used for shuffle buckets.
  const keys = [
    [0, 0], [-0, 0], [-1, 0xffffffff], [-1n, 0],
    [0x7fffffff, 0x7fffffff], [-0x80000000, 0x80000000],
    [0x80000000, 0x41e00000], [-0x80000001, 0xc1c00000],
    [0.25, 0x3fd00000], [0x123456789abcdef0n, 0x88888888],
    [-7.125, 0xc01c8000], [-0x123456789abcdef0n, 0x88888897],
    [1_750_000_000_000, 0x4fb97742], [(1n << 164n) + 0x123456789abcdef0n, 0x88888888],
    [Number.MIN_VALUE, 1], [-(1n << 150n) - 0x123456789abcdef0n, 0x88888897],
    [Number.MAX_VALUE, 0x80100000], [NaN, 0x7ff80000],
    [Infinity, 0x7ff00000], [-Infinity, 0xfff00000],
  ];
  for (const [key, hash] of keys) {
    assert.equal(defaultPartition(key, 2 ** 32), hash, String(key));
    assert.equal(defaultPartition(key, 31), (((hash | 0) % 31) + 31) % 31, String(key));
  }
});

test('supported keys retain equality through serialization and partitioning', () => {
  const array = [1, , { nested: 'é€' }];
  array.label = 'tuple';
  const cycle = { value: 1 }; cycle.self = cycle;
  const map = new Map([['a', { n: 1 }]]); map.set('self', map);
  const set = new Set(['a', 1n]); set.add(set);
  const keys = [
    array, cycle, map, set, new Date(123), /a+b/giu, Buffer.from([0, 255]),
    new Uint16Array([1, 500]), new DataView(Uint8Array.from([1, 2]).buffer),
    Uint8Array.from([1, 2]).buffer,
  ];
  const index = new SparkKeyMap();
  for (const [position, key] of keys.entries()) {
    const copy = deserialize(serialize(key));
    index.set(key, position);
    assert.equal(index.get(copy), position);
    assert.equal(structuralKey(copy), structuralKey(key));
    assert.equal(defaultPartition(copy, 17), defaultPartition(key, 17));
    assert.equal(compareValues(copy, key), 0);
  }
  assert.equal(structuralKey({ value: Symbol() }), undefined);
  assert.equal(structuralKey(new WeakMap()), undefined);
  assert.equal(structuralKey({ fn() {} }), undefined);
  class PrivateKey {
    #value;
    constructor(value) { this.#value = value; }
    value() { return this.#value; }
  }
  const first = new PrivateKey(1);
  const second = new PrivateKey(2);
  index.set(first, 'first');
  assert.equal(structuralKey(first), undefined);
  assert.equal(index.get(first), 'first');
  assert.equal(index.has(second), false);
  let reads = 0;
  const accessor = { get value() { reads += 1; return reads; } };
  const accessorArray = Object.defineProperty([], 0, { get: () => { reads += 1; return reads; } });
  assert.equal(structuralKey(accessor), undefined);
  assert.equal(structuralKey(accessorArray), undefined);
  assert.equal(reads, 0);
  assert.equal(structuralKey(runInNewContext('({ a: [1, 2] })')), structuralKey({ a: [1, 2] }));
  assert.equal(typeof catalog.SparkError, 'function');
  assert.equal(typeof catalog.ShuffleFetchError, 'function');
});

test('ordering handles collection contents, sparse arrays and opaque values', () => {
  const a = [1, , 3]; a.label = 'a';
  const b = [1, undefined, 3]; b.label = 'b';
  assert(compareValues(a, b) < 0);
  assert(compareValues([1], [1, 2]) < 0);
  const first = [1]; first.label = 'a';
  const second = [1]; second.label = 'b';
  assert(compareValues(first, second) < 0);
  for (const [left, right] of [
    [new Map([['a', 1]]), new Map([['a', 2]])],
    [new Set([1]), new Set([2])], [/a/g, /b/g], [/a/g, /a/i],
    [Buffer.from([1]), Buffer.from([2])],
    [Uint8Array.from([1]).buffer, Uint8Array.from([2]).buffer],
    [new Uint8Array([1]), new Uint8Array([2])],
  ]) {
    assert(compareValues(left, right) < 0);
    assert(compareValues(right, left) > 0);
  }
  const cyclic = []; cyclic.push(cyclic);
  assert(compareValues(cyclic, [[]]) < 0);
  assert(compareValues([[]], cyclic) > 0);
  const unprintable = Object.create(null);
  unprintable[Symbol.toStringTag] = 'Opaque';
  assert.equal(typeof compareValues(unprintable, { [Symbol.toStringTag]: 'Opaque' }), 'number');
  const fn = () => {}; fn.toString = () => { throw new Error('unprintable'); };
  assert.equal(typeof compareValues(fn, () => {}), 'number');
  assert.deepEqual(sortValues([undefined, 2, 1], compareValues), [undefined, 1, 2]);
});

test('shuffle copies preserve cycles and isolate mutable built-in values', () => {
  const map = new Map(); map.set('self', map); map.set({ k: 1 }, { n: 1 });
  const set = new Set(); set.add(set); set.add({ n: 1 });
  const source = {
    map, set, date: new Date(123), regexp: /abc/gi,
    buffer: Buffer.from([1, 2]), bytes: new Uint16Array([1, 2]),
    arrayBuffer: new Uint8Array([3]).buffer,
  };
  source.self = source;
  const copy = copyShuffleValue(source);
  assert.notEqual(copy, source);
  assert.equal(copy.self, copy);
  assert.equal(copy.map.get('self'), copy.map);
  assert(copy.set.has(copy.set));
  copy.buffer[0] = 8; copy.bytes[0] = 9; copy.date.setTime(0);
  [...copy.map.values()][1].n = 7;
  assert.equal(source.buffer[0], 1);
  assert.equal(source.bytes[0], 1);
  assert.equal(source.date.getTime(), 123);
  assert.equal([...source.map.values()][1].n, 1);
  assert.equal(copy.regexp.source, source.regexp.source);
  assert.equal(copyShuffleValue(null), null);
  const bare = Object.assign(Object.create(null), { value: { n: 1 } });
  assert.equal(Object.getPrototypeOf(copyShuffleValue(bare)), null);
  assert.notEqual(copyShuffleValue(bare).value, bare.value);
});

test('shuffle values reject state that cannot be copied safely', () => {
  class CustomArray extends Array {}
  class CustomMap extends Map {}
  class CustomSet extends Set {}
  class CustomDate extends Date {}
  class CustomRegExp extends RegExp {}
  class CustomBytes extends Uint8Array {}
  const accessor = Object.defineProperty({}, 'value', { get: () => 3, enumerable: true });
  for (const value of [new WeakMap(), new CustomArray(), new CustomMap(), new CustomSet(),
    new CustomDate(), new CustomRegExp('a'), new CustomBytes(1), new SharedArrayBuffer(4),
    new Uint8Array(new SharedArrayBuffer(4)), accessor, { nested: () => 1 }, () => 1]) {
    assert.throws(() => copyShuffleValue(value), { code: 'UNSUPPORTED_OPERATION' });
  }
});

test('pair-preserving operations retain usable partitioners', async (t) => {
  const context = new SparkContext(new SparkConf({ master: 'local[2]' }));
  t.after(() => context.stop());
  const source = context.parallelizePairs([['a', 1], ['b', 2], ['a', 3]], 2);
  const partitioned = source.partitionBy({ numPartitions: 3, getPartition: (key) => key.length % 3,
    equals(other) { return this === other; } });
  assert.equal(partitioned.partitioner.numPartitions, 3);
  assert.equal(partitioned.partitionBy(partitioned.partitioner), partitioned);
  assert.deepEqual((await source.partitionBy(3).collect()).toSorted(),
    [['a', 1], ['a', 3], ['b', 2]]);
  assert.equal(source.partitionBy(new (await import('../dist/index.js')).HashPartitioner(2))
    .partitioner.numPartitions, 2);
  assert.throws(() => source.partitionBy(null), /valid partitioner/);
  assert.throws(() => source.partitionBy({}), /valid partitioner/);
  const selected = context.parallelizePairs([['a', 1]], 1);
  assert.deepEqual(await source.subtract(selected, 2).collect(), [['b', 2], ['a', 3]]);
  assert.deepEqual(await source.intersection(selected, 2).collect(), [['a', 1]]);
  assert.deepEqual(await source.sample(false, 1).collect(), await source.collect());
  const split = source.randomSplit([1, 1], 123);
  assert.equal((await Promise.all(split.map((rdd) => rdd.count()))).reduce((a, b) => a + b, 0n), 3n);
});

test('unusual arrays keep their identity as keys', async () => {
  const context = new SparkContext(new SparkConf().setMaster('local[2]'));
  try {
    const withHole = [1, , 3];
    const named = Object.assign([1, 2], { name: 'pair' });
    const rows = [withHole, [1, undefined, 3], [1, undefined, 3], named, [1, 2], [1, 2], [1, [2]], [1, [2]]];
    const counts = await context.parallelize(rows, 1).countByValue();
    assert.deepEqual([...counts.values()], [1n, 2n, 1n, 2n, 2n]);
  } finally {
    await context.stop();
  }
});
