# spark-typescript

Build partitioned data pipelines in TypeScript with an API inspired by Apache
Spark. The runtime begins with Spark Core's resilient distributed dataset
(RDD) model: transformations build lazy lineage, and actions evaluate data by
partition.

[Quick start](#quickstart) · [Development](#development) · [License](#license)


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
    .mapToPair((word) => [word, 1] as const)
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
Serializable object keys are grouped by their serialized value.
`repartition()` assigns rows round-robin in input partition order in both
execution modes. Recovery checks the row count of each recomputed partition.
`PairRDD.reduceByKey()`, `groupByKey()`, and `combineByKey()` run map-side
combining and reduce-side merging on workers when callbacks are task-wrapped.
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
The default ordering places `null`, `undefined`, booleans, numbers, bigints,
strings, dates, symbols, objects, and functions in that order. Values within each
type use their natural order or string representation. Supply a comparator to
choose a different order.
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

Workers communicate over HTTP; place them on a trusted network or behind a TLS
terminating proxy. Bind a multi-host worker to `0.0.0.0` and set
`advertisedHost` to its reachable DNS name or IP address. Set
`spark.default.parallelism` when the job needs a task concurrency level
different from the executor count. Treat the token as a worker execution
credential and issue it to trusted job submitters.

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
- Read local text and binary files with `textFile()`, `wholeTextFiles()`, and
  `binaryFiles()`, using `defaultMinPartitions` or an explicit partition count;
  write partitioned text output with `saveAsTextFile()`.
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
- Keyed operations and `countByValue()` group serializable objects by their
  serialized value. Map-returning actions provide standard JavaScript `Map`
  instances.
- Run `collect`, `collectPartitions`, `count`, `countByValue`, `first`, `take`, `takeOrdered`,
  `reduce`, `fold`, `aggregate`, `treeReduce`, `treeAggregate`, `foreach`,
  and `foreachPartition` actions.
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

Apache License 2.0. See [LICENSE](./LICENSE).
