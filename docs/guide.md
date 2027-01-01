# spark-typescript

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Build partitioned data pipelines in TypeScript with an API inspired by Apache
Spark. The runtime begins with Spark Core's resilient distributed dataset
(RDD) model: transformations build lazy lineage, and actions evaluate data by
partition.

[Quick start](#quickstart) · [Documentation index](index.md) · [Development](#development) · [License](#license)


## Quickstart

Install the package with npm:

```sh
npm install spark-typescript
```

Create a local Spark context, build a word-count pipeline, and collect its
results:

```ts
import { SparkConf, SparkContext } from 'spark-typescript';

const spark = new SparkContext(
  new SparkConf().setAppName('word-count').setMaster('local[4]'),
);

try {
  const counts = await spark
    .parallelize(['one two', 'two three', 'three three'], 3)
    .flatMap((line) => line.split(/\s+/))
    .mapToPair<string, number>((word) => [word, 1])
    .reduceByKey((left, right) => left + right)
    .collect();

  console.log(counts);
} finally {
  await spark.stop();
}
```

Transformations such as `map`, `filter`, and `reduceByKey` add work to the RDD
lineage. Actions such as `collect`, `count`, and `reduce` evaluate that work.
`SparkContext` accepts `local`, `local[n]`, `local[*]`, `local[n,maxFailures]`,
`local[*,maxFailures]`, and `remote` masters. Task concurrency follows the
configured local parallelism or the number of remote executors multiplied by
`spark.executor.cores`. Actions in the same context share those task slots. Nested work yields its slot while it waits
for child tasks, and `take()` reuses shuffle output across partition probes.
Local tasks share the JavaScript event loop. `mapInWorkers()` and remote
workers provide CPU parallelism.

Use `mapInWorkers()` for CPU-intensive maps on local worker threads. The pool
shares the context's `local[n]` concurrency limit and is released when the
context stops. Pass captured values explicitly as a plain object.

```ts
const factor = 3;
const numbers = spark.range(0, 1_000, 1, 4);
const scaled = await numbers.mapInWorkers((value) => value * factor, { factor }).collect();
```

Inputs, results, and captures can contain the plain values supported by shuffle.
The mapper can be asynchronous and can access `TaskContext`. Work is submitted
in batches of up to 1,024 rows, so an early action can evaluate ahead within a
batch. Cancellation terminates a busy worker thread. On remote contexts the
method runs the mapper through the configured executors.

Local `aggregate()`, `treeAggregate()`, and `aggregateByKey()` copy ordinary
class instances with their prototypes. Use plain data for state with private
fields, custom built-in subclasses, remote execution, or disk spilling.

## Ordered and paired rows

Use `takeOrdered(k)` for the smallest values and `top(k)` for the largest.
Both keep the earliest rows when several values tie at the cutoff. Input
order follows the partition index, then the row position within the partition.
A custom comparator returns a finite number, with zero for equal ranks.

```ts
const scores = spark.parallelize([
  { name: 'Ada', score: 8 },
  { name: 'Bo', score: 8 },
  { name: 'Cal', score: 9 },
], 2);
const byScore = spark.task((a: { score: number }, b: { score: number }) => a.score - b.score);
const leaders = await scores.top(2, byScore);
console.log(leaders.map(row => row.name)); // ['Cal', 'Ada']
```

Each task keeps up to `k` candidates. The driver merges each finished
partition into a single set of up to `k` rows. With the default ordering,
an uncached range can compute the selected values directly from its start
and step. `zipWithIndex()` uses known source sizes to assign bigint indexes.

Use `zip()` for inputs with matching partition sizes. Local and remote tasks
read one pair at a time, so `zip(other).take(1)` can stop at the first pair.
A full read checks the length of each partition. Use `zipPartitions()` to
consume each side independently. Spark closes partially read inputs when
the callback's output ends.

## Persistence and statistics

Use `cache()` or `persist(StorageLevel.MEMORY_ONLY)` to retain partitions in
memory. `StorageLevel.DISK_ONLY` stores serialized partitions in a temporary
directory on the driver. `StorageLevel.MEMORY_AND_DISK` keeps partitions in
memory up to the per-RDD `spark.storage.memoryLimit` budget and stores the
remaining partitions on disk. The default budget is 64 MiB. The runtime
measures serialized size for this budget. Set `spark.local.dir` to choose the
temporary directory. Persisted disk values and checkpoints use the Node.js V8
serializer. Both reject class instances, since a stored instance would lose its
class. Convert instances to plain objects first.

Actions return copies of persisted rows, so changing a collected row leaves the
cache intact. Rows containing class instances share their original references.
Treat those rows as read-only.

Call `unpersist()` to release partitions and choose another storage level.
The context also releases its persisted files when it stops. Use
`getStorageLevel()` to inspect the current level.

Call `stats()` once to get the count, sum, mean, extrema, variance and
standard deviation. On an untransformed number range, `stats()` and
`sum()` use the range bounds and step. The sum rounds once, when the
integer total is converted to a number. It is independent of partition
count. The usual count job still runs, so caches and checkpoints are
populated. Spark computes the size of a plain uncached range directly from its bounds.

For other numeric RDDs, `stats()` scans the rows once. The mean tracks
rounding corrections, while `sum()` follows partition addition order.
Use `stdev()` directly for very large or very small measurements. It takes
the square root before restoring the original units.

`histogram()` returns bigint counts. For a plain, uncached number range,
it computes the counts from the range step and bucket edges without
scanning the rows. For other inputs, it merges each partition's bucket
counts as it finishes.

Approximate
`countApprox(timeoutMs, confidence)`, `countByValueApprox()`, and
`countByKeyApprox()` return a `PartialResult` after the timeout or earlier
when the job finishes. Inspect `initialValue` and `isInitialValueFinal`,
then await `getFinalValue()` for the exact result. The confidence bounds use a
Poisson model for the partitions still being processed. A signal can cancel
the underlying job.

`partitionBy()` records the resulting partitioner. Key-preserving
transformations retain it, and `getPartition()` exposes the partition
assignment. `HashPartitioner` uses the same structural hash as the default
partitioning function.

With the built-in hash partitioner, `lookup(key)` reads one output partition
and checks key equality within it. A shuffle may still need all input
partitions. For repeated lookups, cache the partitioned RDD and call
`count()` once to fill the cache. RDDs with a custom partitioner or an unset partitioner
scan all partitions.

## Iceberg RDDs

Pass an opened Iceberg table to a local Spark context. Each action plans the selected files once and streams rows through the RDD partitions. Iceberg applies the scan predicate, projection and deletes.

```ts
import { LocalTable } from 'iceberg-typescript/table';

const orders = await LocalTable.open('./warehouse/orders');
const ids = spark.read.iceberg(orders, {
  columns: ['id'],
  where: { op: 'eq', column: 'region', value: 'APAC' },
}, 4);
console.log(await ids.take(10));
```

The third argument sets the partition count and defaults to the context's parallelism. Set `snapshotId` or `ref` in the scan options for a historical read. File descriptors stay on the driver and each partition opens its own row stream. Use `take` for a global row limit.

## Shared storage

Local paths and `file://` URLs work by default. Register each bucket or HDFS
authority on the driver using your configured clients. This example uses the
AWS SDK's S3 client with local S3 Platform and the SDK credential chain.
Adjust the endpoints and create the bucket before running it.

```ts
import { S3 } from '@aws-sdk/client-s3';
import { HdfsConfiguration } from 'hadoop-typescript';
import { HadoopUri, Path } from 'hadoop-typescript/common/fs';
import { HdfsFileSystem } from 'hadoop-typescript/hdfs';
import { SparkConf, SparkContext, s3FileSystem, hdfsFileSystem } from 'spark-typescript';

const s3 = new S3({ endpoint: 'http://127.0.0.1:9000', region: 'us-east-1', forcePathStyle: true });
const authority = '127.0.0.1:8020';
const hdfs = new HdfsFileSystem(new HdfsConfiguration(), new HadoopUri('hdfs', authority, '/'));
const sc = new SparkContext(new SparkConf({ master: 'local[2]' }))
  .registerFileSystem('s3://lake', s3FileSystem(s3, 'lake'))
  .registerFileSystem('hdfs://' + authority, hdfsFileSystem(hdfs, Path));

try {
  sc.setCheckpointDir('s3://lake/state');
  const lines = sc.textFile('s3a://lake/input');
  lines.checkpoint();
  await lines.count();
  console.log(lines.getCheckpointFile());
  await lines.saveAsTextFile('hdfs://' + authority + '/results/run-1');
} finally {
  await sc.stop();
  s3.destroy();
  await hdfs.close();
}
```

Save the printed URI. In a fresh context with the same bucket registered,
`await sc.checkpointFile<string>(uri)` restores the RDD. Use trusted checkpoints
created with the partition count in the `_SUCCESS` marker.

Use exact remote file or directory paths. By default the driver stages data under
`spark.local.dir`, so reserve space for the full input and output. Workers receive
partitions from the driver. Local paths also support wildcard patterns.

Choose a fresh output directory for each run. HDFS publishes by renaming a
staging directory. S3 uses conditional writes and publishes
`_SUCCESS` last. Spark readers wait for a complete directory by rejecting
listings containing `_SPARK_WRITING`. After an interrupted run, confirm the writer
has stopped and verify all expected parts and the completion marker before
clearing a leftover claim. Use a fresh prefix for retries.

With Spark, S3 Platform and Hadoop built in sibling directories, run
`node --test scripts/test-storage.mjs` from Spark for local integration tests.

### Direct worker reads

For remote jobs, configure each worker with its own storage client. Give each
reader access to the data its authenticated jobs may read. The driver supplies
file URIs and partition IDs. Storage credentials stay with each client.

```ts
// On each worker
const worker = await SparkWorkerServer.start({
  authToken,
  fileSystems: { 's3://lake': s3FileSystem(workerS3, 'lake') },
});

// On the driver, using a remote SparkContext
sc.registerFileSystem('s3://lake', s3FileSystem(driverS3, 'lake'), { workerReads: true });
const sizes = sc.textFile('s3a://lake/input', 8).map(sc.task(line => line.length));
console.log(await sizes.sum());
```

For HDFS, use the same authority on both sides and register
`hdfsFileSystem(hdfs, Path)` with the client for each process. Configure every
executor before enabling the option. Each task checks for a configured reader and reports a task error if it needs one.

The driver lists files and checks checkpoint completion markers. Workers stream
text lines and checkpoint partitions, and load each whole text or binary file
into memory. With one plain text file, `textFile(uri, 8)` assigns eight byte
ranges. Workers use S3 Range requests or HDFS seeks and finish each line on
the worker that owns its first byte. Keep inputs stable for the duration of
the action. For directories with multiple files,
Spark assigns sorted groups of complete files. Aggregate large datasets on
workers before collecting results.

### Compressed text partitions

For repeated reads, store a single file in the
[seekable Zstandard format](https://github.com/facebook/zstd/blob/dev/contrib/seekable_format/zstd_seekable_compression_format.md)
with a `.zst` extension. With `workerReads` enabled, the driver reads the seek
table and workers start at the frame containing each partition boundary.
This works on read-only roots. Workers finish lines across frame boundaries.

For ordinary gzip, deflate and Zstandard streams, enabling both worker options
lets one worker decode the input once per evaluation and write a temporary
seekable Zstandard file with 1 MiB frames. Workers then read ranges in parallel.
Allow space for this compressed copy and grant write access to sibling
`.spark-tasks-*` directories. Spark removes the copy after the evaluation.
Read-only roots stream each ordinary file through one decoder. Multiple input
files can be decompressed in parallel across tasks.

### Direct worker writes

Register writers on each executor and opt in on the driver. The read and write
options are independent. This example enables both for a fresh worker and context.

```ts
// Worker process
const storage = s3FileSystem(workerS3, 'lake');
const worker = await SparkWorkerServer.start({
  authToken,
  fileSystems: { 's3://lake': storage },
  fileWriters: { 's3://lake': storage },
});

// Driver process
sc.registerFileSystem('s3://lake', s3FileSystem(driverS3, 'lake'), {
  workerReads: true, workerWrites: true,
});
sc.setCheckpointDir('s3://lake/checkpoints');
const lines = sc.textFile('s3://lake/input/events.txt', 8);
lines.checkpoint();
await lines.saveAsTextFile('s3://lake/results/run-2');
```

Use the same registrations with `hdfsFileSystem(hdfs, Path)` for HDFS. Wrap
custom `stringify` callbacks with `sc.task()`. Workers stream text and
checkpoint bytes to unique attempt paths. Each task waits for the writer to
accept each chunk before sending the next one. Custom adapters can implement
`openStage()` for streaming or `stagePart()` for local file staging.

S3 starts with 8 MiB parts and doubles the part size every 512 completed
parts up to 128 MiB by default. Smaller objects use one PUT. With 10,000 parts,
the default schedule accommodates 1,054 GiB per object. Configure the ceiling
on each writer with `s3FileSystem(client, bucket, { maxPartMiB: 64 })`.
The range is 8 through 1,024 MiB. Budget memory for each concurrent writer,
including a temporary copy while assembling a part. The driver publishes winning
attempts with server-side copies, using multipart copies for large objects.
Workers abort unfinished uploads when a task ends with an error. Configure storage lifecycle cleanup for
uploads left by process crashes. HDFS streams to open files, moves winning
parts into a private directory, and renames it into place.

Give workers write access to sibling `.spark-tasks-*` directories and the driver
permission to publish and clean up those attempts. After a process crash,
remove abandoned attempt directories once their jobs have stopped.

## Remote workers

Start an authenticated worker and submit serializable task callbacks to it:

```ts
import { SparkConf, SparkContext, SparkWorkerServer } from 'spark-typescript';

const token = process.env.SPARK_EXECUTOR_TOKEN!;
const worker = await SparkWorkerServer.start({
  host: '127.0.0.1',
  port: 7077,
  authToken: token,
});
const spark = new SparkContext(
  new SparkConf()
    .setMaster('remote')
    .setExecutors([worker.url], token),
);

try {
  const multiplier = 3;
  const multiply = spark.task((value: number) => value * multiplier, { multiplier });
  const values = await spark.parallelize([1, 2, 3, 4], 4)
    .map(multiply)
    .collect();
  console.log(values);
} finally {
  await spark.stop();
  await worker.close();
}
```

Use `SparkContext.task(callback, captures)` to package a callback and its
explicitly named values for worker execution. Captures are serialized with the
task, so callbacks can run on any configured executor. Worker transformations
include `map`, `flatMap`, `filter`, `mapPartitions`,
`mapPartitionsWithIndex`, `mapToPair`, `keyBy`, `mapValues`, `flatMapValues`,
`keys`, `values`, and `glom`. They run from `parallelize()`,
`parallelizePairs()`, `range()`, and partitions prepared by the coordinator.
Workers expose task cancellation through `TaskContext.get().signal` and report
task errors to the driver for retry handling. `foreach()` and
`foreachPartition()` also run task-wrapped callbacks on workers.
Capture a `Broadcast` to make its read-only value available in a worker
callback, and capture a long or double accumulator to add updates that the
driver commits after a successful task attempt. Remote workers cache each
broadcast once. Call `unpersist()` to release worker copies after active tasks
finish. Later tasks receive the value again. Call `destroy()` to release the
broadcast permanently, or stop the Spark context to release its broadcasts.

`RDD.repartition()` and `PairRDD.partitionBy()` redistribute records through
disk-backed worker shuffle blocks. Map tasks partition records on workers,
reducer tasks fetch the matching blocks, and action completion releases the
blocks. When a map output is lost, the driver recomputes it and prefers another
worker for the replacement. Recovery follows the `spark.task.maxFailures` limit.
Arrays and plain objects are grouped by their contents. Plain objects with
the same properties compare equal in any property order. Dates, byte arrays, maps, and sets also support value
comparison. Map and set entries use insertion order for comparison. Keep keys
unchanged while an operation uses them.
`repartition()` assigns rows round-robin in input partition order in both
execution modes. Recovery checks the row count of each recomputed partition.
`PairRDD.reduceByKey()`, `groupByKey()`, and `combineByKey()` run map-side
combining and reduce-side merging on workers when callbacks are task-wrapped.
Set `spark.memory.limit` to enable disk spilling for `sortByKey()` in local and
remote execution, and for local `combineByKey()` map-side combiners. Values such
as `256m`, `512MiB`, or a byte count are supported. The configured budget is
divided across the context's default parallelism. Local scratch files use
`spark.local.dir`, and remote worker shuffle files use
`SparkWorkerServerOptions.shuffleDirectory`. Remote map output uses bounded
chunks with an 8 MiB per-task buffer by default, reducers read those chunks
incrementally, and remote sorting merges disk-backed sorted runs. Spill files
are removed when the action completes. Byte estimates track serialized sort or
combiner state approximately, and the final action result is returned in memory.
### Merge high-cardinality keys in smaller groups

For local keyed aggregations, set `spark.memory.limit` and optionally set
`spark.shuffle.reduceBuckets` to an integer from 1 through 1024. The default
of 1 keeps the original order. Larger settings divide each reducer's spill
slices by key hash and merge one bucket at a time. Each key stays in its
original output partition, with values merged in their original order.
Keys within a partition appear in bucket order.

```ts
const conf = new SparkConf({ master: 'local[2]' })
  .set('spark.memory.limit', '64m')
  .set('spark.shuffle.reduceBuckets', '16');
const spark = new SparkContext(conf);
```

Start with 8 or 16 buckets and check `peakReduceKeys` in the
[job metrics](job-metrics.md). More buckets create more disk reads. The
largest bucket, individual combiners and final result still need memory.
For a single hot key, use a compact accumulator such as a sum or count.
Remote workers use their existing shuffle plan.

### Other keyed operations

`join()`, outer joins, and `cogroup()` shuffle both inputs and combine
matching keys on reducer workers.

`RDD.subtract()` removes left rows that appear on the right.
`PairRDD.subtractByKey()` compares only the keys and reuses any input
with the requested hash partitioning. Both keep duplicates and preserve
the order of surviving left rows within each output partition. Rows with
the same key can now be interleaved with other keys.

Subtraction combines duplicate right keys before shuffling them. Each
reducer keeps its set of right keys in memory and streams the left rows
through it. Increase the partition count if that set is large. Upgrade
remote workers before the driver so they recognize the subtraction plan.

`RDD.intersection()` returns each shared value once. Each input combines
duplicates before the shuffle. Each reducer holds the distinct right keys
for its partition in memory and filters the distinct left keys against them.
Increase the partition count if that set is large. For remote intersections,
upgrade workers before the driver so they recognize the intersection plan.

`RDD.cartesian()` pairs selected input partitions on workers.
`RDD.union()` selects parent partitions and `coalesce()` combines them on workers.
`RDD.zip()` and task-wrapped `zipPartitions()` combine matching partitions on workers.
`RDD.zipWithIndex()` counts rows per partition, then assigns partition-ordered indices on workers.
`RDD.zipWithUniqueId()` assigns partition-strided IDs on workers without a count pass.
`RDD.sample()` uses the same seeded per-partition sampling on workers as in local execution.
`RDD.randomSplit()` applies seeded partition boundaries on workers.
`PairRDD.sampleByKey()` applies key-specific seeded sampling on workers.
`PairRDD.sampleByKeyExact()` counts each key per source partition, then applies
seeded exact selections on workers while keeping the original partitions.
`RDD.pipe()` streams partition values through commands on workers.
Remote `count()` and task-wrapped `reduce()`, `fold()`, `aggregate()`,
`treeReduce()`, and `treeAggregate()` combine values within each partition on
workers. `take()` stops each worker at its requested quota, and ordered actions
return only each partition's best candidates for coordinator merging.
The default ordering compares `null` and `undefined` first, followed by booleans,
numbers, bigints, strings, dates, symbols, arrays, and objects. Arrays are
compared element by element. Objects are compared by sorted property names and
their values. Supply a comparator to choose a different order.
`takeSample()` uses the same seeded draws locally and on workers. For an
uncached range, it computes values from the selected positions. Sampling
with replacement works directly with the requested number of draws.
Sampling without replacement visits every position to keep seeds reproducible.
For transformed inputs, workers return just the selected rows to the driver.
`PairRDD.lookup()` filters value-equal keys on workers, and `countByValue()` combines
value-equal values through a worker shuffle.
Cached and checkpointed remote partitions can feed later worker stages.
`sortByKey()` and `sortBy()` sample key ranges, shuffle by range, and sort each
range on its reducer worker. Local sorting also samples ranges and keeps equal
keys together within a partition. Sampling and shuffling each read the input
when sorting into multiple partitions. Use `cache()` to reuse an expensive
input lineage across those passes.
`PairRDD.repartitionAndSortWithinPartitions()` sorts each reducer's partition
on its worker. Use `SparkContext.task()` for custom remote partitioners,
comparators, and combiners, and pass their values through explicit captures.
Shuffle values can contain plain objects, arrays, maps, sets, dates, regular
expressions, and byte arrays. Convert custom class instances to plain objects
before shuffling and reconstruct them in a later transformation when needed.
This keeps mutable values independent across shuffle consumers.

Workers use HTTP on loopback. For network connections, pass a `tls` option with
PEM `key` and `cert` values to `SparkWorkerServer.start()` and connect using its
HTTPS URL. The driver must trust the certificate authority. A TLS-terminating
proxy can also provide HTTPS. Bind a multi-host worker to `0.0.0.0` and set
`advertisedHost` to its reachable DNS name or IP address. For an intentionally
unencrypted private connection, enable `allowInsecureHttp` on the worker and
in `SparkConf`. Treat the token as a worker execution credential and issue it to trusted job
submitters, because tasks run with access to host APIs.

A worker runs each task on its own thread. `maxConcurrentTasks` limits how many
run at once and defaults to the number of CPUs, with a minimum of four. The
driver sends each executor one task at a time. Set `spark.executor.cores` to
send more, or `spark.default.parallelism` to set the total directly. Threads
belong to one driver context and are reused by its later tasks. A thread whose
built-in globals were changed by a task is replaced, while the state of imported
modules can remain visible to later tasks.

Tasks have a five-minute deadline per attempt. Set
`spark.task.timeoutMs` or `SparkConf({ taskTimeoutMs })` to adjust it for
long-running tasks. A value of zero disables the deadline. The clock starts when a worker
thread is available, excluding queue time. Remote attempts can
retry on another configured worker. The driver stops using an executor that
refuses connections or misses several heartbeats, moves its tasks, and
recomputes its shuffle output. Local `local[n]` runs a failed task once.
Use `local[n,maxFailures]` to set a different attempt limit. Make external side
effects idempotent across attempts.

Cancellation signals reach `TaskContext.get().signal`. A local task retains its
slot until its callback settles, and `stop()` waits for active callbacks to
finish. Tasks can request shutdown themselves. Workers renew context leases
through `spark.executor.heartbeatIntervalMs`, which defaults to 30 seconds.
Workers release abandoned context data after `contextLeaseMs`, which defaults to
two minutes. Set the heartbeat interval well below the worker lease duration
when customizing either value.

## SQL and DataFrames

Install `spark-sql` and use the `spark-typescript/sql` entry point to query
RDD-backed DataFrames:

```sh
npm install spark-typescript spark-sql
```

```ts
import { SparkSession } from 'spark-typescript/sql';

const spark = SparkSession.builder()
  .appName('sales-summary')
  .master('local[4]')
  .getOrCreate();

try {
  const sales = spark.createDataFrame(
    spark.sparkContext.parallelize([
      [1, 'north', 12],
      [2, 'south', 18],
      [3, 'north', 7],
    ], 3),
    [
      { name: 'id', type: 'integer' },
      { name: 'region', type: 'string' },
      { name: 'amount', type: 'integer' },
    ],
    'sales',
  );

  const result = await spark.sql(
    'SELECT region, SUM(amount) AS total FROM sales GROUP BY region ORDER BY region',
  ).collect();
  console.log(result);
} finally {
  await spark.stop();
}
```

`DataFrame` provides `select`, `filter`, `where`, `groupBy`, `orderBy`,
`limit`, `distinct`, `collect`, `count`, `schema`, and `show`. Register a
derived DataFrame with `registerDataFrameAsTable()` to use it in another SQL
query. Pass `{ replace: true }` to use a name again, or remove a table with
`dropTable()`. Existing DataFrames keep the tables they were created with, and
can also use names that are registered later.
Call `groupBy().agg('COUNT(*) AS total')` for a global aggregate.
Use `registerTable(name, provider)` to query a `spark-sql` table provider,
including one created by `icebergSource()`, directly from the session.
Use `sqlOptions()` on the builder to configure SQL limits for a session,
such as `{ limits: { maxWorkingMemoryBytes: 1024 ** 3 } }`. This session
ignores `spark.sql.` settings and lists them in a warning.
Spark-compatible SQL behavior follows the Spark 4.1.3 reference suite
used by [`spark-sql`](https://github.com/Lakehouse-Typescript/spark-sql).

### Iceberg DataFrames

Use `spark.read.iceberg(table, options)` with an opened table. Spark SQL plans
the scan when an action runs. The options accept a snapshot ID or a named
reference. Use `spark.table(name)` for providers registered in the session.

```ts
import { LocalTable } from 'iceberg-typescript/table';
import { writableIcebergSource } from 'spark-sql';
import { SparkSession } from 'spark-typescript/sql';

const spark = new SparkSession();
try {
  const orders = await LocalTable.open('./warehouse/orders');
  const copy = await LocalTable.open('./warehouse/orders_copy');
  spark.registerTable('orders_copy', writableIcebergSource(copy));
  const selected = spark.read.iceberg(orders)
    .filter("region = 'APAC'")
    .select('id', 'amount');
  await selected.writeTo('orders_copy').append();
  console.log(await spark.table('orders_copy').count());
} finally {
  await spark.stop();
}
```

The example uses an existing destination with matching `id` and `amount`
fields. Append maps columns by name and streams the frame through the
registered provider in a single SQL INSERT. Each call appends its input once.

## Server-backed Spark sessions

Install the Spark Connect client and its Arrow dependency:

```sh
npm install spark-typescript spark-sql ts-spark-connector arrow-typescript
```

Connect to a running Spark Connect server with the `spark-typescript/connect`
entry point. DataFrame plans and SQL execute on the Spark server:

```ts
import { SparkSession } from 'spark-typescript/connect';

const spark = SparkSession.builder()
  .config('spark.connect.url', 'sc://localhost:15002')
  .getOrCreate();

try {
  const rows = await spark.sql(
    'SELECT category, COUNT(*) AS total FROM events GROUP BY category',
  ).collect();
  console.log(rows);
} finally {
  await spark.stop();
}
```

For HiveServer2 access, run `npm install spark-typescript spark-sql hive-driver` and import
`connectSparkThrift` from `spark-typescript/thrift`. Both server-backed entry
points re-export the clients maintained by `spark-sql`.

## Current API

- Create partitioned RDDs from JavaScript iterables with `parallelize()` or
  `parallelizePairs()`, or lazy numeric sequences with `range()`. Use
  `emptyRDD()` for a zero-partition RDD,
  or pass a partition count to `emptyRDD(n)` or `parallelize([], n)` for empty
  partitions.
- Read local and [shared files](#shared-storage) with `textFile()`, `wholeTextFiles()`, and `binaryFiles()`.
  `textFile()` uses `defaultParallelism` by default. The other readers use
  `defaultMinPartitions`. Each accepts an explicit partition count.
  `textFile()` reads `.gz`, `.deflate`, and `.zst` files as one partition each,
  and `wholeTextFiles()` decompresses them too. `.bz2`, `.lz4`, and `.snappy`
  files are rejected. Wildcards skip names that start with `.` or `_` unless the
  pattern spells them out.
  Write partitioned text output with `saveAsTextFile()`. Objects are written as
  JSON.
- In remote mode, the driver resolves file paths through its registered filesystems. File contents
  become available to worker transformations through the RDD.
- Run each partition through an external process with `pipe()`. Output is read
  until every process of the command closes it. Background processes that keep
  the output open but stay silent for ten seconds after the command exits are
  stopped with a warning. The limit is one second if the command left some of its
  input unread. Processes that remain once the output has closed are stopped too.
- Connect to Spark clusters through the `connect` and `thrift` entry points.
- Execute serializable partition callbacks on authenticated worker servers with
  `SparkWorkerServer` and `SparkContext.task()`.
- Apply lazy `map`, `flatMap`, `filter`, `mapPartitions`, `zipPartitions`, and
  `union` transformations. Combine a list of RDDs with `SparkContext.union()`.
- Build keyed RDDs with `keyBy()` or `mapToPair()`, then aggregate and join with
  the pair RDD operations. Outer joins wrap matched values with `some()` and
  unmatched values with `none` so `undefined` remains a valid matched value.
- Keyed operations and `countByValue()` group supported objects by their
  contents. Map-returning actions provide standard JavaScript `Map` instances.
  Pair-preserving transformations such as `filter()`, `union()`, and
  `coalesce()` retain pair operations.
- Inspect a pair RDD's `partitioner` after `partitionBy()`, keyed aggregation,
  or `cogroup()`. Value-only transformations retain this metadata. A repeated
  `partitionBy()` with the same partitioner reuses the existing partitions.
- Run `collect`, `collectPartitions`, `count`, `countByValue`, `first`, `take`, `takeOrdered`,
  `reduce`, `fold`, `aggregate`, `treeReduce`, `treeAggregate`, `foreach`,
  and `foreachPartition` actions.
- Summarize numeric RDDs with `sum()`, `mean()`, `stats()`, `variance()`,
  `sampleVariance()`, `stdev()`, and `sampleStdev()`. `histogram()` accepts a
  bucket count or increasing bounds and returns bounds and bigint counts. The
  final bucket includes its upper bound.
- Draw seeded random samples with `sample()`, `sampleByKey()`,
  `sampleByKeyExact()`, and `randomSplit()`, and fixed-size samples with
  `takeSample()`.
- Name RDDs with `setName()`, inspect lineage with `toDebugString()`, job stages with
  `SparkContext.plan()`, retain computed partitions with `cache()`, and cut long
  lineages with checkpoint files.
- Track successful task updates with `SparkContext.longAccumulator()` and
  `doubleAccumulator()`.
- Share read-only task data with `SparkContext.broadcast()` and release it with
  `destroy()` after the last use.
- Use asynchronous callbacks when a task needs asynchronous I/O.

## Apache Spark compatibility

Use these results from comparisons with Apache Spark 4.1.4 when porting a job.

- `textFile()` reads directories inside an input directory. Spark reports an error.
- `histogram()` of an empty RDD returns empty bounds and counts, and `mean()`
  returns `NaN`. Spark reports an error and returns `0`.
- `0` and `-0` are the same key, as in a JavaScript `Map`.
- `pipe()` also returns output that background processes write after the command
  exits. Spark can miss it.
- `show()` prints lowercase `null` and formats whole doubles as integers.
- Shuffle output is computed again for each action. Use `cache()` to reuse it.

## Development

Use Node.js 22.15 or later. Install dependencies, typecheck, build, and run the
runtime checks:

```sh
npm ci
npm run check
```

Run the coverage suite to check the 99% line target and view the branch and
function results. The summary is written to `coverage/coverage-summary.json`.

```sh
npm run test:coverage
```

## License

Apache License 2.0. See [LICENSE](../LICENSE).
