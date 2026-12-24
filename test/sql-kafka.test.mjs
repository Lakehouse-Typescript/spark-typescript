import assert from 'node:assert/strict';
import test from 'node:test';
import { SparkSession } from '../dist/sql.js';
import { kafkaSource } from '../dist/kafka-source.js';

function fixture(t) {
  const spark = new SparkSession();
  t.after(() => spark.stop());
  const start = 9007199254740993n;
  const events = [];
  const record = offset => ({topic: 'orders', partition: 0, offset, key: null,
    value: new Uint8Array([1]), timestamp: 123n, headers: [{key: 'x', value: null}]});
  const client = {
    admin: {topics: {async fetchOffsetBounds() {
      events.push('bounds');
      return [{partition: 0, low: start, high: start + 5n}];
    }}},
    consumer(options) {
      assert.equal(options.enableAutoCommit, false);
      assert.equal(options.groupId, undefined);
      let polls = 0;
      return {
        async assign(targets) { assert.deepEqual(targets, [{topic: 'orders', partition: 0}]); },
        async seek(_, offset) { events.push(offset); },
        async poll() {
          events.push('poll');
          if (++polls === 1) return [];
          return [record(start + 2n), record(start + 4n), record(start + 5n)];
        },
        async position() { return start + 2n; },
        async close() { events.push('close'); },
      };
    },
  };
  return {spark, start, events, options: {client, topic: 'orders', includeHeaders: true}};
}

test('lazy Kafka reads preserve gaps, bigint offsets, headers and exclusive ends', async t => {
  const {spark, start, events, options} = fixture(t);
  const frame = spark.read.kafka(options);
  assert.deepEqual(events, []);
  const rows = await frame.collect();
  assert.deepEqual(rows.map(row => row[4]), [start + 2n, start + 4n]);
  assert.equal(rows[0][5].epochNanoseconds, 123000000n);
  assert.deepEqual(rows[0][6].elements[0].fields, {key: 'x', value: null});
  assert.deepEqual(events, ['bounds', start, 'poll', 'poll', 'close']);
  assert.equal(await frame.count(), 2n);
  assert.equal(await spark.read.kafka({...options, startingOffsets: 'latest'}).count(), 0n);
  assert.equal(events.filter(e => e === 'close').length, 2);
});

test('Kafka validates retained offsets and freezes explicit maps', async t => {
  const {spark, start, events, options} = fixture(t);
  const endingOffsets = {0: start + 3n};
  const frame = spark.read.kafka({...options, endingOffsets});
  endingOffsets[0] = start;
  assert.equal(await frame.count(), 1n);
  await assert.rejects(spark.read.kafka({...options, startingOffsets: {0: 0n}}).count(), /offset range/);
  assert.equal(events.filter(e => e === 'close').length, 1);
});

test('early iterator return and cancellation close the private consumer', async t => {
  const {options, events} = fixture(t);
  const controller = new AbortController();
  const source = await kafkaSource({...options, batchSize: 1}, controller.signal);
  const iter = source.scan({columns: []});
  assert.equal((await iter.next()).value.rowCount, 1);
  await iter.return();
  assert.equal(events.at(-1), 'close');
  const cancelled = source.scan({columns: []});
  await cancelled.next();
  controller.abort(new Error('stop'));
  await assert.rejects(cancelled.next(), /stop/);
  assert.equal(events.filter(e => e === 'close').length, 2);
});
