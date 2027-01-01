import type { Column, SqlRow, TableProvider } from 'spark-sql';
import {
  Broadcast,
  DoubleAccumulator,
  HashPartitioner,
  PairRDD,
  RDD,
  SparkConf,
  SparkContext,
  SparkWorkerServer,
  StatCounter,
  StorageLevel,
  PartialResult,
  LongAccumulator,
  none,
  some,
  type Option,
  type BoundedDouble,
  type Partitioner,
  type PipeTextEncoding,
  TaskContext,
} from 'spark-typescript';
import { DataFrame, SparkSession } from 'spark-typescript/sql';
import { SparkSession as ConnectSparkSession } from 'spark-typescript/connect';
import { connectSparkThrift } from 'spark-typescript/thrift';
import type { SparkWorkerServerOptions } from 'spark-typescript/worker';

const context = new SparkContext(
  new SparkConf().setAppName('api-types').setMaster('local[2]'),
);
const remoteContext = new SparkContext(
  new SparkConf({
    master: 'remote',
    executorUrls: ['http://localhost:7077'],
    executorToken: 'this-is-a-long-test-token',
  }),
);
const remoteTask = remoteContext.task((value: number) => value * 2);
const workerStart: Promise<SparkWorkerServer> = SparkWorkerServer.start({
  host: '127.0.0.1',
  port: 7077,
  authToken: 'this-is-a-long-test-token',
});
const workerOptions: SparkWorkerServerOptions = {
  icebergCatalogs: { wh: { async loadTable() { return { async *scan() { yield { id: 1n }; } }; } } },
  host: '0.0.0.0',
  advertisedHost: 'executor.example',
  authToken: 'this-is-a-long-test-token',
};
const accumulator: LongAccumulator = context.longAccumulator('total');
const doubleAccumulator: DoubleAccumulator = context.doubleAccumulator('average');
accumulator.add(1n);
doubleAccumulator.add(1.5);
const accumulated: bigint = accumulator.value();
const average: number = doubleAccumulator.avg();
const broadcast: Broadcast<readonly number[]> = context.broadcast([1, 2, 3]);
const broadcastValue: readonly number[] = broadcast.value;
// @ts-expect-error Broadcast instances are created by SparkContext.
new Broadcast(0, [1, 2, 3], () => undefined);
const numbers: RDD<number> = context.parallelize([1, 2, 3]);
const mixed = context.parallelize([1, 'two', null]);
const onlyNumbers: RDD<number> = mixed.filter((value) => typeof value === 'number');
const asyncFiltered: RDD<number | string | null> = mixed.filter(async (value) => value !== null);
const optionalPairs = context.parallelizePairs<string, number | null>([['a', 1], ['b', null]]);
const presentPairs = optionalPairs.filter((pair): pair is readonly [string, number] => pair[1] !== null);
const sums: PairRDD<string, number> = presentPairs.filter(([, n]) => n > 0).reduceByKey((a, b) => a + b);
void [onlyNumbers, asyncFiltered, sums];
const threadedNumbers: RDD<number> = numbers.mapInWorkers((value) => value * 2);
void threadedNumbers;
const initialPairs: PairRDD<string, number> = context.parallelizePairs([
  ['one', 1],
  ['two', 2],
]);
const filteredPairs: PairRDD<string, number> = initialPairs
  .filter(([, value]) => value > 0)
  .union(initialPairs)
  .coalesce(2)
  .repartition(3)
  .distinct()
  .sample(false, 1)
  .sortBy(([key]) => key)
  .reduceByKey((left, right) => left + right);
const splitPairs: readonly PairRDD<string, number>[] = initialPairs.randomSplit([1, 2]);
const partitioner: Partitioner<string> | null = initialPairs.partitionBy(2).partitioner;
const hashPartitioner: Partitioner<string> = new HashPartitioner<string>(2);
const stored: RDD<number> = context.parallelize([1, 2]).persist(StorageLevel.MEMORY_AND_DISK);
const level: StorageLevel = stored.getStorageLevel();
const estimate: Promise<PartialResult<BoundedDouble>> = stored.countApprox(100, 0.95);
const groupedEstimate: Promise<PartialResult<ReadonlyMap<number, BoundedDouble>>> =
  stored.countByValueApprox(100);
// @ts-expect-error Partial results are created by approximate actions.
new PartialResult();
void partitioner;
void hashPartitioner;
void filteredPairs;
void splitPairs;
const unionedNumbers: RDD<number> = context.union([
  numbers,
  context.emptyRDD<number>(),
]);
// @ts-expect-error RDD instances are created by SparkContext.
new RDD<number>();
// @ts-expect-error Pair RDD instances are created by SparkContext.
new PairRDD<string, number>();
// @ts-expect-error TaskContext instances are created by Spark tasks.
new TaskContext();
const emptyNumbers: RDD<never> = context.emptyRDD();
const defaultMinPartitions: number = context.defaultMinPartitions;
const rangedNumbers: RDD<number> = context.range(0, 100, 2, 4);
const rangedBigInts: RDD<bigint> = context.range(0n, 100n, 2n, 4);
const namedNumbers: RDD<number> = numbers.setName('numbers');
numbers.checkpoint();
const isNumbersCheckpointed: boolean = numbers.isCheckpointed();
const numbersCheckpointFile: string | null = numbers.getCheckpointFile();
context.setCheckpointDir('/tmp/spark-checkpoints');
const checkpointDirectory: string | null = context.getCheckpointDir();
const pairs: PairRDD<string, bigint> = numbers.mapToPair((value) => [
  String(value),
  BigInt(value),
]);
const keyedNumbers: PairRDD<number, number> = numbers.keyBy(async (value) =>
  value % 2,
);
const pipedNumbers: RDD<string> = numbers.pipe(
  ['node', '-e', 'process.stdin.pipe(process.stdout)'],
);
const pipeEncoding: PipeTextEncoding = 'utf-8';
const partitionZipped: RDD<string> = numbers.zipPartitions(
  context.parallelize(['one', 'two', 'three']),
  (left, right) => {
    void left;
    void right;
    return ['zipped'];
  },
);
const reduced: PairRDD<string, bigint> = pairs.reduceByKey((left, right) => left + right);
const sampledPairs: PairRDD<string, bigint> = pairs.sampleByKey(
  false,
  new Map([['one', 0.5]]),
  7,
);
const exactlySampledPairs: PairRDD<string, bigint> = pairs.sampleByKeyExact(
  false,
  new Map([['one', 0.5]]),
  7,
);
const joinedPairs: PairRDD<string, readonly [bigint, Option<string>]> =
  pairs.leftOuterJoin(context.parallelizePairs([['one', 'value']]));
const presentText: Option<string> = some('present');
const absentText: Option<string> = none;
const count: Promise<bigint> = reduced.count();
const numericStats: Promise<StatCounter> = numbers.stats();
const numericSum: Promise<number> = numbers.sum();
const histogram: Promise<readonly [readonly number[], readonly bigint[]]> = numbers.histogram(4);
// @ts-expect-error Numeric actions require number elements.
numbers.map(String).mean();
void numericStats;
void numericSum;
void histogram;
const partitionRows: Promise<number[][]> = numbers.collectPartitions();
const treeTotal: Promise<number> = numbers.treeAggregate(
  0,
  async (total, value) => total + value,
  (left, right) => left + right,
);
const treeReduced: Promise<number> = numbers.treeReduce(
  (left, right) => left + right,
  3,
);
const foreach: Promise<void> = numbers.foreach(async (value) => {
  void value;
});
const foreachPartition: Promise<void> = numbers.foreachPartition(async (values) => {
  for await (const value of values) void value;
});
const sample: Promise<number[]> = numbers.takeSample(false, 2, 7);
const rows: Promise<readonly (readonly [string, bigint])[]> = reduced.collect();
const taskPartition: number = TaskContext.get().partitionId;
const plan = context.plan(reduced);
const stages = plan.stages.map((stage) => stage.kind);
const sqlRows: RDD<SqlRow> = context.parallelize([[1, 'one']]);
const schema: readonly Column[] = [
  { name: 'id', type: 'integer' },
  { name: 'label', type: 'string' },
];
const session = SparkSession.builder()
  .appName('api-types')
  .master('local[2]')
  .config('spark.default.parallelism', 2)
  .sqlOptions({ limits: { maxWorkingMemoryBytes: 1024 ** 3 } })
  .getOrCreate();
const lanceFrame: DataFrame = session.read.lance('items.lance', { versionAsOf: 2n, batchSize: 128 });
const deltaFrame: DataFrame = session.read.delta('orders', { versionAsOf: 3n, batchSize: 128 });
const changes: DataFrame = session.read.hudi('./orders', {queryType: 'incremental', beginInstantTime: '20260101000000000'});
const deltaWrite: Promise<void> = changes.write.format('delta').mode('append').partitionBy('region')
  .options({txnAppId: 'orders', txnVersion: 42n}).option('maxRowsPerFile', 10000).save('./out', {signal: new AbortController().signal});
void deltaWrite;
void session.compactHudi('./orders');
void changes.writeTo('wh.sales.orders_copy').overwritePartitions();
const datedDelta: DataFrame = session.read.delta('orders', { timestampAsOf: new Date() });
const loadedFrame: DataFrame = session.read.format('iceberg').load('wh.sales.orders');
const groupedSums: DataFrame = loadedFrame.groupBy('region').sum('amount', 'tax');
const appendResult = loadedFrame.writeTo('wh.sales.orders_copy').append();
const icebergFrame: DataFrame = session.read.iceberg('wh.sales.orders', { snapshotId: 1n });
const icebergIds = session.sparkContext.read.iceberg('wh.sales.orders', { columns: ['id'] }).map(row => row.id);
const parquetFrame: DataFrame = session.read.parquet(['part-1.parquet', 'part-2.parquet'] as const);
const parquetFile: DataFrame = session.read.parquet('part-1.parquet');
const partitionedRange: DataFrame = session.range(5n, 0n, -1n, 2);
const dataFrame: DataFrame = session.createDataFrame(sqlRows, schema, 'items');
declare const provider: TableProvider;
const registered: SparkSession = session.registerTable('provider_items', provider);
const selected: Promise<SqlRow[]> = dataFrame
  .where('id > 0')
  .select('label')
  .collect();
const remoteSession: ConnectSparkSession = ConnectSparkSession.builder()
  .config('spark.connect.url', 'sc://localhost:15002')
  .getOrCreate();
const thriftConnection = connectSparkThrift({ host: 'localhost', port: 10000 });

void count;
void registered;
void remoteTask;
void workerStart;
void workerOptions;
void partitionRows;
void initialPairs;
void unionedNumbers;
void presentText;
void absentText;
void namedNumbers;
void emptyNumbers;
void defaultMinPartitions;
void rangedNumbers;
void rangedBigInts;
void isNumbersCheckpointed;
void numbersCheckpointFile;
void checkpointDirectory;
void treeTotal;
void treeReduced;
void foreach;
void foreachPartition;
void sample;
void accumulated;
void average;
void broadcastValue;
void rows;
void sampledPairs;
void exactlySampledPairs;
void keyedNumbers;
void pipedNumbers;
void pipeEncoding;
void partitionZipped;
void taskPartition;
void stages;
void selected;
void remoteSession;
void thriftConnection;
