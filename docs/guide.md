# spark-typescript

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
configured local parallelism or the number of remote executors. Actions in the
same context share those task slots. Nested work yields its slot while it waits
for child tasks, and `take()` reuses shuffle output across partition probes.
Local tasks share the JavaScript event loop. Separate worker processes provide
CPU parallelism.

Use `mapInWorkers()` for CPU-intensive maps on local worker threads. The pool
shares the context's `local[n]` concurrency limit and is released when the
context stops. Pass captured values explicitly as a plain object.

```ts
const factor = 3;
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

## Persistence and statistics

Use `cache()` or `persist(StorageLevel.MEMORY_ONLY)` to retain partitions in
memory. `StorageLevel.DISK_ONLY` stores serialized partitions in a temporary
directory on the driver. `StorageLevel.MEMORY_AND_DISK` keeps partitions in
memory up to the per-RDD `spark.storage.memoryLimit` budget and stores the
remaining partitions on disk. The default budget is 64 MiB. The runtime
measures serialized size for this budget. Set `spark.local.dir` to choose the
temporary directory. Persisted disk values use the Node.js V8 serializer.

Call `unpersist()` to release partitions and choose another storage level.
The context also releases its persisted files when it stops. Use
`getStorageLevel()` to inspect the current level.

Numeric RDDs support `sum()`, `mean()`, `stats()`, variance and standard
deviation actions, and `histogram()`. Counts use bigint values. Approximate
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
  const multiply = spark.task((value) => value * multiplier, { multiplier });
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
Arrays and plain objects are grouped by their contents. Object property order
does not affect equality. Dates, byte arrays, maps, and sets also support value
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
`join()`, outer joins, `subtractByKey()`, and `cogroup()` shuffle both inputs
and combine matching keys on reducer workers.
`RDD.subtract()` and `intersection()` use keyed shuffles for worker-side set operations.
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
`takeSample()` counts rows per partition and selects seeded rows on workers, returning
only the requested sample to the driver.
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
in `SparkConf`. Set
`spark.default.parallelism` when the job needs a task concurrency level
different from the executor count. Treat the token as a worker execution
credential and issue it to trusted job submitters. Each task has its own
JavaScript globals and runs with access to host APIs.

Tasks have a five-minute deadline per attempt. Set
`spark.task.timeoutMs` or `SparkConf({ taskTimeoutMs })` to adjust it for
long-running tasks. A value of zero disables the deadline. Remote attempts can
retry on another configured worker. Local `local[n]` runs a failed task once.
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
query. Call `groupBy().agg('COUNT(*) AS total')` for a global aggregate.
Use `registerTable(name, provider)` to query a `spark-sql` table provider,
including one created by `icebergSource()`, directly from the session.
Use `sqlOptions()` on the builder to configure SQL limits for a session,
such as `{ limits: { maxWorkingMemoryBytes: 1024 ** 3 } }`.
Spark-compatible SQL behavior follows the Spark 4.1.3 reference suite
used by [`spark-sql`](https://github.com/Lakehouse-Typescript/spark-sql).

## Server-backed Spark sessions

Install the optional `spark-sql` peer for server-backed sessions:

```sh
npm install spark-typescript spark-sql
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

For HiveServer2 access through Spark Thrift Server, import
`connectSparkThrift` from `spark-typescript/thrift`. Both server-backed entry
points re-export the clients maintained by `spark-sql`.

## Current API

- Create partitioned RDDs from JavaScript iterables with `parallelize()` or
  `parallelizePairs()`, or lazy numeric sequences with `range()`. Use
  `emptyRDD()` for a zero-partition RDD,
  or pass a partition count to `emptyRDD(n)` or `parallelize([], n)` for empty
  partitions.
- Read local files with `textFile()`, `wholeTextFiles()`, and `binaryFiles()`.
  `textFile()` uses `defaultParallelism` by default. The other readers use
  `defaultMinPartitions`. Each accepts an explicit partition count. Write
  partitioned text output with `saveAsTextFile()`.
- In remote mode, file paths refer to the driver filesystem. File contents
  become available to worker transformations through the RDD.
- Run each partition through an external process with `pipe()`.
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
  `destroy()` when it is no longer needed.
- Use asynchronous callbacks when a task needs asynchronous I/O.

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
