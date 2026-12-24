import type { SparkContext } from './context.js';
import { INTERNAL_FACTORY_TOKEN } from './internal.js';
import { connectorBatches } from './execution/file-blocks.js';
import type { Column, SqlValue, TableProvider } from 'spark-sql';
import { invalidArgument } from './errors.js';

import type { KafkaPartition, KafkaReadClient, KafkaRecord, OffsetRange } from './kafka-partition.js';

type Offsets = Readonly<Record<number, bigint>>;
export interface KafkaReadOptions {
  readonly client: KafkaReadClient;
  readonly workerClient?: string;
  readonly topic: string;
  readonly startingOffsets?: 'earliest' | 'latest' | Offsets;
  readonly endingOffsets?: 'latest' | Offsets;
  readonly batchSize?: number;
  readonly includeHeaders?: boolean;
}

function binary(bytes: Uint8Array | null): SqlValue {
  return bytes === null ? null : { kind: 'binary', bytes };
}

const fields: readonly (Column & { read(row: KafkaRecord): SqlValue })[] = [
  {name: 'key', type: 'binary', nullable: true, read: row => binary(row.key)},
  {name: 'value', type: 'binary', nullable: true, read: row => binary(row.value)},
  {name: 'topic', type: 'string', nullable: false, read: row => row.topic},
  {name: 'partition', type: 'integer', nullable: false, read: row => row.partition},
  {name: 'offset', type: 'bigint', nullable: false, read: row => row.offset},
  {name: 'timestamp', type: 'timestamptz', nullable: true, read: row => row.timestamp === -1n
    ? null : {kind: 'timestamp', epochNanoseconds: row.timestamp * 1000000n, withTimeZone: true}},
  {name: 'headers', type: 'list', nullable: false, read: row => ({
    kind: 'list', elements: row.headers.map(({key, value}) => ({
      kind: 'struct', fields: {key, value: binary(value)},
    })),
  })},
];

export async function kafkaSource(options: KafkaReadOptions, signal: AbortSignal, context?: SparkContext): Promise<TableProvider> {
  const {client, topic, startingOffsets = 'earliest', endingOffsets = 'latest', batchSize = 1024} = options;
  signal.throwIfAborted();
  const bounds = await client.admin.topics.fetchOffsetBounds(topic);
  signal.throwIfAborted();
  const partitions = new Set(bounds.map(b => b.partition));
  if (!bounds.length || partitions.size !== bounds.length) throw invalidArgument('Invalid Kafka partition metadata');
  for (const offsets of [startingOffsets, endingOffsets]) {
    if (typeof offsets === 'object' && Object.keys(offsets).length !== bounds.length) {
      throw invalidArgument('Provide Kafka offsets for every partition');
    }
  }
  const ranges = bounds.map(({partition, low, high}) => {
    const start = startingOffsets === 'earliest' ? low
      : startingOffsets === 'latest' ? high : startingOffsets[partition];
    const end = endingOffsets === 'latest' ? high : endingOffsets[partition];
    if (typeof start !== 'bigint' || typeof end !== 'bigint' || start < low || start > end || end > high) {
      throw invalidArgument(`Invalid Kafka offset range for ${topic} partition ${partition} [${low}, ${high})`);
    }
    return {target: {topic, partition}, start, end};
  });
  const schema = options.includeHeaders ? fields : fields.slice(0, -1);
  return {
    columns: schema.map(({name, type, nullable}) => ({name, type, nullable})),
    async *scan(request) {
      const active = request.signal ? AbortSignal.any([signal, request.signal]) : signal;
      const readers = request.columns.map(column => {
        const field = schema.find(item => item.name === column.name);
        if (!field) throw invalidArgument('Unknown Kafka column ' + column.name);
        return field.read;
      });
      if (!options.workerClient) {
        yield* scanRanges(client, ranges, readers, batchSize, active);
        return;
      }
      if (!context?.isRemote) throw invalidArgument('Kafka workerClient requires a remote Spark context');
      const plans = ranges.filter(range => range.start < range.end).map((range, outputPartitionId): KafkaPartition => ({
        ...range, kind: 'kafka', outputPartitionId, clientName: options.workerClient!,
        columns: request.columns.map(column => column.name), batchSize,
      }));
      if (!plans.length) return;
      const partitions = context._createRDD<SqlValue[]>(
        INTERNAL_FACTORY_TOKEN, 'KafkaPartitionRDD', plans.length, [],
        () => { throw invalidArgument('Kafka worker scan requires a remote context'); },
        async id => ({ source: plans[id]!, operations: [] }),
      );
      yield* connectorBatches(partitions, request.columns.length, batchSize, active);
    },
  };
}

export async function* scanKafkaPartition(
  source: KafkaPartition, clients: ReadonlyMap<string, KafkaReadClient>, signal: AbortSignal,
) {
  const client = clients.get(source.clientName);
  if (!client) throw invalidArgument('Missing worker Kafka client ' + source.clientName);
  const readers = source.columns.map(name => {
    const field = fields.find(item => item.name === name);
    if (!field) throw invalidArgument('Unknown Kafka column ' + name);
    return field.read;
  });
  for await (const batch of scanRanges(client, [source], readers, source.batchSize, signal)) {
    for (let i = 0; i < batch.rowCount; i++) yield batch.vectors.map(vector => vector.get(i));
  }
}

async function* scanRanges(
  client: KafkaReadClient, ranges: readonly OffsetRange[], readers: readonly ((row: KafkaRecord) => SqlValue)[],
  batchSize: number, active: AbortSignal,
) {
  for (const {target, start, end} of ranges) {
    const {topic} = target;
    active.throwIfAborted();
    if (start === end) continue;
    const consumer = client.consumer({enableAutoCommit: false, autoOffsetReset: 'none',
      maxPollRecords: batchSize, isolationLevel: 'read_uncommitted'});
    try {
      await consumer.assign([target]);
      active.throwIfAborted();
      await consumer.seek(target, start);
      let cursor = start;
      let idle = 0;
      while (cursor < end) {
        active.throwIfAborted();
        const records = await consumer.poll({signal: active});
        active.throwIfAborted();
        const previous = cursor;
        let count = 0;
        for (const record of records) {
          if (record.topic !== topic || record.partition !== target.partition || record.offset < cursor) {
            throw invalidArgument('Kafka consumer returned an unexpected partition or offset');
          }
          if (record.offset >= end) { cursor = end; break; }
          cursor = record.offset + 1n;
          count++;
        }
        if (!records.length) {
          // Compacted logs and control records can advance the position without returning rows.
          cursor = await consumer.position(target, {signal: active});
          if (cursor < previous || (cursor === previous && ++idle >= 10)) {
            throw new Error(`Kafka scan stalled at ${topic}/${target.partition} offset ${previous}`);
          }
        }
        if (cursor > previous) idle = 0;
        for (let base = 0; base < count; base += batchSize) {
          active.throwIfAborted();
          const first = base;
          yield {rowCount: Math.min(batchSize, count - first), vectors: readers.map(read => ({
            get: (i: number) => read(records[first + i]!),
          }))};
        }
      }
    } finally {
      await consumer.close();
    }
  }
}
