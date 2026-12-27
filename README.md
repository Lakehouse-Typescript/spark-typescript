# Spark TypeScript — Distributed data pipelines

Build partitioned data pipelines in TypeScript with a Spark-inspired RDD API and local or remote workers. Chain transformations to describe a computation, then run an action to evaluate the partitions.

Node.js 22.15.0+ · [`spark-typescript` on npm][lh-pkg] · [Ecosystem][lh-hub]

[Quick start](#quick-start) · [Choose a reader](#choose-a-reader) · [Iceberg catalogs](#iceberg-catalogs) · [Streaming](#streaming-dataframes) · [Features](https://github.com/Lakehouse-Typescript/spark-typescript/blob/main/FEATURES.md) · [Guides](docs/index.md) · [Development](#development) · [License](LICENSE)

## Quick start

```sh
npm install spark-typescript
```

Save this as `example.mts` and run `node --experimental-strip-types example.mts`.
It counts words across three partitions. The counts are `one: 1`, `two: 2`,
and `three: 3` in any order. Filtering empty strings before `mapToPair`
keeps blank lines and leading whitespace out of the word counts.

```ts
import { SparkConf, SparkContext } from "spark-typescript";

const spark = new SparkContext(
  new SparkConf().setAppName("word-count").setMaster("local[4]"),
);

try {
  const counts = await spark
    .parallelize(["one two", "  two three", "", "three three"], 3)
    .flatMap((line) => line.split(/\s+/).filter(Boolean))
    .mapToPair<string, number>((word) => [word, 1])
    .reduceByKey((left, right) => left + right)
    .collect();
  console.log(counts);
} finally {
  await spark.stop();
}
```

The transformations build a plan. Calling `collect()` runs it and brings
the result to the driver. Reducing by key first means the driver receives
one count per distinct word. Use `take(10)` in place of `collect()` to
inspect a small sample when there are many keys.

The [guide](docs/guide.md) covers remote workers, SQL and DataFrames, and
server-backed sessions. See the [documentation index](docs/index.md) for
examples by topic.

## Choose a reader

The word count above uses `spark-typescript` alone. Add the packages for
your data source when you switch to `SparkSession` from `spark-typescript/sql`.

| Read | Install alongside `spark-typescript` |
| --- | --- |
| [Hudi tables](#local-dataframe-writes) | `npm install spark-sql hudi-typescript` |
| [Local Iceberg tables](#iceberg-catalogs) | `npm install spark-sql iceberg-typescript` |
| [Delta tables](#delta-dataframes) | `npm install spark-sql delta-typescript` |
| [Parquet files](#parquet-dataframes) | `npm install spark-sql parquet-typescript` |
| [Lance datasets](#lance-dataframes) | `npm install spark-sql lance-typescript arrow-typescript` |

Try the [local Delta and Iceberg example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/delta-spark-iceberg.md)
to create a table, filter it with Spark, and compare the two formats.

## Embedded execution

Use the columnar and execution entry points directly in a local process.
The range computes values on demand. Filtering keeps a view of the matching
positions and projection reuses the original column buffers.

```ts
import { bigintRange } from "spark-typescript/columnar";
import { filterColumnBatches, projectColumns } from "spark-typescript/execution";

const batches = bigintRange(0n, 10n).batches();
const evens = filterColumnBatches(batches, ({ vectors, index }) =>
  vectors[0]!.get(index) % 2n === 0n,
);
for await (const batch of evens) {
  const projected = projectColumns(batch, [0]);
  console.log(projected.rowCount); // 5
}
```

The predicate receives a cursor for the current call. Retain the values you
need when keeping results beyond the lifetime of a source buffer.

For a bounded page, pass the offset plus the limit as the fourth argument
to `filterColumnBatches`. It stops after that many matches. Use
`computedColumnBatches` for lazy computed columns with a per-row cache or
`projectedRowBatches` for a row consumer. Both take expressions that read
the cursor directly. `createExpressionKernels` binds SQL comparisons,
three-valued logic, membership, ranges and conditional expressions to the
frontend's coercion and comparison functions.

`createJoinMatch` compiles a row matcher for `probeRows`. Number slots from
the left input through the right input, whichever side builds the index.
List every slot read by the residual predicate in `predicateSlots`, or leave
it undefined to evaluate the complete row. The predicate receives a
borrowed row for the duration of the call. Pass the reuse flag only when
the probe operator owns the row. A bucket with multiple candidates keeps
the original probe intact for every comparison.

For grouped counts, `countJoinColumns` skips null keys and null values.
`packJoinedCounts` returns transferable key and count vectors when all
keys fit signed 64-bit integers and all counts are safe integers. An
undefined result tells the caller to use the general aggregation path.

For larger inputs, `spark-typescript/execution/spill` provides an external
sorter and temporary stores for sorted runs, join indexes and aggregate
states. A `SpillPolicy` supplies memory accounting, operator byte limits and
application errors. The stores load Node's built-in SQLite on demand. Close
each manually opened store in a `finally` block. The sorter manages its own
store and cleans up when a consumer exits the loop early.

## Iceberg catalogs

The following integration snippets use an existing Spark session (`spark`)
and a catalog (`catalog`) that contains the example tables.
Register a catalog with a `loadTable(identifier, options)` method on either
the session or its SparkContext. Both readers share the registration.
Use a catalog-qualified name or pass an opened Iceberg table directly.

```ts
spark.registerIcebergCatalog('warehouse', catalog)
const name = 'warehouse.analytics.orders'
const orders = spark.read.iceberg(name).filter("region = 'APAC'")
const ids = await orders.select('customer_id').limit(20).collect()

const rows = spark.sparkContext.read.iceberg(name, {
  columns: ['customer_id', 'amount'],
  where: { op: 'eq', column: ['region'], value: 'APAC' },
}, 4)
const totals = rows
  .mapToPair(row => [row.customer_id, BigInt(String(row.amount))])
  .reduceByKey((a, b) => a + b)
```

Use the format reader when the storage format comes from configuration.
It accepts `iceberg`, `parquet`, `delta`, `hudi`, and `lance`. Grouped sums take column names and
produce one result column per input, such as `sum(amount)`.

```ts
const sales = spark.read.format('iceberg').load('warehouse.sales.orders')
const amounts = await sales.filter("country = 'JP'")
  .groupBy('customer_id').sum('amount').collect()
await sales.writeTo('warehouse.sales.orders_copy').append()
```

Append targets an existing table and maps columns by name. A registered
provider takes precedence over a catalog name. The driver streams rows
into one Iceberg append, using the destination's partition spec. Spark
reports commit errors to the caller. If the commit outcome is uncertain,
check the destination snapshot history before retrying.

Named reads resolve the table on the driver once per action. Pass `{ snapshotId }` to
read a specific snapshot. Quote identifier components containing dots with
backticks. The local DataFrame reader uses the table's column scan. The local
RDD reader shares one file plan across partitions and passes each group
of tasks to the table's scan method. A catalog that manages its own file
planning supplies a single row stream. Use `take(n)` for a global RDD limit.

For distributed reads, register the same catalog name on each worker
using its own catalog client. Use a qualified name on the driver for
both RDDs and DataFrames.

```ts
const worker = await SparkWorkerServer.start({
  authToken,
  icebergCatalogs: { warehouse: workerCatalog },
})
```

The driver pins a snapshot ID or metadata location and assigns data file
paths. Each worker resolves the table and matches the paths to its own
Iceberg scan tasks, including their delete files and residual predicates.
The table must expose a row scan. A file-plannable table also supplies
`planFiles` and accepts the chosen tasks as the second argument to `scan`.
Named DataFrame scans stage projected rows in bounded shuffle blocks.
An opened DataFrame table handle stays on the driver.

To verify both interfaces with a built Iceberg checkout, run
`node scripts/test-iceberg-workers.mjs ../iceberg-typescript` after building Spark.

## Lance DataFrames

Install `lance-typescript` 0.5.0 or later and `arrow-typescript` alongside
`spark-typescript` and `spark-sql`.
Pass a local dataset directory or file URL. The driver opens a snapshot
per action and streams selected fields as Arrow batches. Fixed-size
embedding vectors appear as SQL lists. Use `batchSize` to set the source
row cap and `toColumnBatches()` to consume results incrementally.

```ts
const items = spark.read.format('lance').load('./items.lance')
const sample = await items.filter('id >= 100').select('id', 'embedding').limit(5).collect()
const pinned = spark.read.lance('./items.lance', { versionAsOf: 3n })
const release = spark.read.lance('./items.lance', { tag: 'release' })
```

The reader supports a branch with an optional version, or a tag.
Counts track visible rows after deletions. Spark SQL applies the final
filter and forwards compatible integer comparisons and string equality
to Lance for pruning.

For remote reads, register the same dataset on each worker with
`lanceDatasets: { items: '/mnt/items.lance' }` in `SparkWorkerServer.start`.
Use a Lance build with `scanFragmentBatches` on the workers.

```ts
const distributed = spark.read.lance('./items.lance', { workerDataset: 'items' })
const ids = await distributed.select('id').collect()
```

The driver resolves the snapshot and plans one task per fragment. Workers
open that version at their registered paths and verify the schema and
fragment metadata, including deletions, before reading projected fields.
The driver handles metadata counts and reads local data by default.

## Kafka DataFrames

Pass a connected Kafka Platform client to read a finite batch. Each action
captures every partition’s current offset bounds. The default range starts
at the earliest retained offset and stops before the captured high offset.

```ts
const orders = spark.read.kafka({ client, topic: 'orders', batchSize: 512 })
const sample = await orders.select('topic', 'partition', 'value').limit(10).collect()

// Pin the half-open ranges for a topic with two partitions.
const replay = spark.read.kafka({
  client, topic: 'orders', includeHeaders: true,
  startingOffsets: { 0: 10n, 1: 20n },
  endingOffsets: { 0: 15n, 1: 28n },
})
for await (const batch of replay.toColumnBatches()) {
  console.log(batch.rowCount)
}
```

By default the driver scans one partition at a time with a private, manually assigned
consumer using read-uncommitted isolation. Group offsets stay unchanged.
Spark closes each consumer and the caller retains ownership of the client.
The default batch size is 1,024 records. Rows contain binary key and value,
topic, partition, bigint offset and timestamp. Optional headers preserve
duplicate keys and their original order. Explicit offsets must cover every
partition and fall within the retained range. A scan reports an error after
ten consecutive polls with an unchanged position.

For distributed reads, register a client for the same Kafka cluster on
each worker with `SparkWorkerServer.start({ authToken, kafkaClients: { events: workerKafka } })`.
The driver pins one range per nonempty partition. Workers use their own
connections and send projected rows through Spark shuffle blocks. Retries
reuse the pinned offsets. Quote the SQL keyword `offset` in expressions.

```ts
const remoteOrders = spark.read.kafka({ client, topic: 'orders', workerClient: 'events' })
const positions = await remoteOrders.select('partition', '`offset`').limit(10).collect()
```

Run `node scripts/test-kafka-reader.mjs ../kafka-platform` against a built
Kafka Platform checkout to exercise a local two-partition broker.

## Local DataFrame writes

Use `frame.write` to save a DataFrame to a local directory. Install the
packages for both formats from the reader table above. This example reads a
Hudi snapshot and appends one batch of country totals to Delta.

```ts
import { SparkSession } from 'spark-typescript/sql'

const spark = SparkSession.builder().master('local[4]').getOrCreate()
try {
  const revenue = spark.read.hudi('./orders')
    .filter("status = 'completed'")
    .groupBy('country').sum('amount')
  await revenue.write.format('delta').mode('append')
    .options({ txnAppId: 'country-revenue', txnVersion: 1n })
    .save('./revenue')
} finally {
  await spark.stop()
}
```

Reuse a transaction version for a retry of the same input. Increase it for
each new batch. A fresh snapshot includes earlier orders, so use incremental
input for successive batches or overwrite the totals with each full snapshot.

The driver streams the query into the selected writer. Parquet is the
default. New tables take their schema from the DataFrame. Use
`.partitionBy('region')` to choose identity partitioning on creation.
The default mode is `errorifexists`. Choose `ignore` to skip an existing
destination, `append` to add data, or `overwrite` to replace it. Pass
`{ signal }` as the second argument to `save` for cancellation.

| Format | Write behavior |
| --- | --- |
| Delta | Native transactions. Providers with `overwriteBatches` support streaming replacement, `maxRowsPerFile`, `maxBufferedBytes`, `maxActivePartitions`, `targetFileSizeBytes` and append `retries`. Earlier providers support replacements up to 100,000 rows. |
| Iceberg | Local tables use the native partition spec and snapshot commits. Use `writeTo(name).append()` or `writeTo(name).overwritePartitions()` for registered or catalog tables. |
| Hudi | Supply `recordKey` on creation. Choose `orderingFields` for event ordering and `tableType` for copy-on-write or merge-on-read. Append mode defaults to upsert. |
| Parquet | Use a dedicated dataset directory. `compression` and `maxRowsPerFile` control file encoding and size. Readers may see individual files arrive during an append. |

For Hudi, set `operation` to `insert` or `bulk_insert` for streaming ingestion
of new records. Upserts retain incoming rows for deduplication and deletes
retain keys. Use `insert_overwrite` for incoming partitions or
`insert_overwrite_table` for the whole table. Read changes from a starting
instant or read compacted base files with `queryType: 'read_optimized'`.

```ts
await orders.write.format('hudi').mode('append')
  .options({ recordKey: 'id', orderingFields: 'ts', tableType: 'MERGE_ON_READ' })
  .save('./orders')
const changes = spark.read.hudi('./orders', {
  queryType: 'incremental', beginInstantTime, endInstantTime,
})
await spark.compactHudi('./orders')
```

Run `node scripts/test-delta-sql.mjs /path/to/built-delta` to exercise
SQL inserts, updates, deletes, merges, time travel and full replacement
against a local build that exports `writableDeltaSource`.

### Check the files with Apache Spark

After building the package, run `node scripts/lakehouse-fixtures.mjs ./fixtures`
with a fresh directory. The script writes 10,001 rows in each format. Run
the verifier with PySpark and the matching connector jars in each environment.

```sh
python scripts/verify-lakehouse.py delta ./fixtures --jars "$DELTA_SPARK,$DELTA_STORAGE"
python scripts/verify-lakehouse.py iceberg ./fixtures --jars "$ICEBERG_RUNTIME"
python scripts/verify-lakehouse.py hudi ./fixtures --jars "$HUDI_BUNDLE"
python scripts/verify-lakehouse.py parquet ./fixtures
```

The verifier checks row count, distinct IDs, ID range, checksum and the
Unicode city assigned to every ID. Add `--write-back` to each Python command
to create JVM tables, then run
`node scripts/lakehouse-fixtures.mjs ./fixtures --read-back` to check those
tables with the TypeScript readers. These checks run separately from CI.

## Delta DataFrames

Install `delta-typescript` alongside `spark-typescript` and `spark-sql`.
The reader opens the Delta transaction log on the first action and
resolves the latest snapshot on subsequent actions. Use `versionAsOf`
or `timestampAsOf` for a repeatable historical read.

```ts
const live = spark.read.format('delta').load('./orders')
const historical = spark.read.delta('./orders', { versionAsOf: 12n })
const earlier = spark.read.delta('./orders', {
  timestampAsOf: '2025-06-30T12:00:00Z',
  batchSize: 2048,
})
const totals = await historical.groupBy('region').sum('amount').collect()
```

The driver streams projected columns from the selected Delta snapshot.
The Delta adapter applies supported predicates and Spark SQL evaluates
the final filter. `batchSize` sets the source batch size independently
of the page size requested by `toColumnBatches()`.

When you register a live Delta DataFrame with `registerDataFrameAsTable`,
each scan reads the latest snapshot and matches columns by name. Queries keep
returning the same values when you drop unrelated columns. Each requested
column must still be present with a compatible type. To expose a new schema,
register the frame again with `{ replace: true }` before creating a new query.

To distribute reads, register the same table on each worker with
`deltaTables: { orders: '/mnt/orders' }` in `SparkWorkerServer.start`.
Use a Delta build with `selectFiles` on workers.

```ts
const orders = spark.read.delta('./orders', { workerTable: 'orders' })
const eu = await orders.filter("region = 'EU'").select('id').collect()
```

The driver resolves the version and groups active files by Spark parallelism.
Workers open that version, verify the table and file metadata, and apply
Delta's partition values and deletion vectors. Each worker resolves the
registered name to its own local path.

## Parquet DataFrames

Install `spark-sql` and `parquet-typescript` alongside `spark-typescript`
to read a Parquet file. The first action opens the file and reads its
schema. Each action resolves the current file at the supplied path.

```ts
const orders = spark.read.parquet('orders.parquet')
const totalRows = await orders.count()
const recent = orders.filter('id > 100').select('id', 'amount')
for await (const batch of recent.toColumnBatches({ batchSize: 1024 })) {
  console.log(batch.rowCount)
}
```

Pass a file path, file URL, local directory, or an ordered array of paths.
For a registered Spark filesystem with `size` and `readRange`, use a trailing
slash to list a directory. Directory scans sort visible `.parquet` files
by path. Files can reorder columns and must agree on column names and types.
A column becomes nullable if any file marks it optional.

The driver reads footers for schema discovery and counts. With remote
executors and `workerReads: true`, install `parquet-typescript` on each
worker and register a filesystem with range reads. Workers decode one file
per task and stage projected rows in shuffle blocks before the driver
reads them in file order. Allow temporary disk space for these blocks.
Local scans stream directly. SQL receives up to 4,096 rows at a time and
applies filters. Decoder memory also depends on page and row group sizes.
Use `registerDataFrameAsTable` to query the frame by name.

## Range DataFrames

Use `spark.range(end)` or `spark.range(start, end, step, numPartitions)`.
The step defaults to one. The end is exclusive. Inputs accept safe integers
or signed 64-bit bigint values and the output column `id` contains bigints.

```ts
const ids = spark.range(1_000_000_000)
const size = await ids.count() // 1000000000n
const first = await ids.limit(3).collect() // [[0n], [1n], [2n]]
const descending = spark.range(10n, 0n, -2n, 4)
```

Local ranges use lazy column vectors. An explicit partition count or a
remote session routes scans through Spark's partition scheduler. Counting
the original range uses its bounds. Derived frames run their own query.

## Streaming DataFrames

Use `for await (const row of frame.toLocalIterator())` to consume one row
at a time. For column access, `frame.toColumnBatches({ batchSize: 1024 })`
returns an async iterator of batches with `rowCount` and `vectors`. Each
vector serves values through `get(index)`. Consume each batch before the
next read or set `copy: true` to keep independent values. Both iterators
close the query on early exit. Registered DataFrames can pass column
views directly to the next SQL query.

## SQL over RDD partitions

`SparkSession.createDataFrame` uses the RDD provider automatically. A SQL
frontend can also register it directly from `spark-typescript/execution/rdd`.
The provider shares known row counts from `parallelize()` and `range()`
with the SQL planner, including through one-to-one maps.

```ts
import { rddTableProvider } from "spark-typescript/execution/rdd";

const events = rddTableProvider(context.parallelize([[1], [2], [3]], 2), [
  { name: "id", type: "integer" },
] as const);
session.register("events", events);
```

An unfiltered `COUNT(*)` returns a validated count from each partition.
For bounded direct projections ordered by integer, bigint or boolean columns,
compatible frontends can request stable candidates with `partitionTopN`.
Workers retain up to the limit plus offset per partition. The driver merges
candidates in partition and row order for ties. The regular scan handles
residual filters, profiling, explicit memory budgets and other key types.

For counts and integer sums and averages, workers return partial totals
for global or grouped aggregation. The driver merges these in source order.
Each worker flushes its map at 4,096 distinct groups. Running sum bounds
let the SQL frontend detect overflow even when later values cancel it.

Two remote RDD tables in the same context can use a keyed shuffle for
equality joins. Spark measures small driver-resident inputs from
`parallelize()` and fully materialized in-memory cached RDDs and can broadcast
a hash table to the workers. For inner
joins it selects the smaller eligible index by serialized size. For left,
right, semi and anti joins it keeps the preserved side as the probe input.
Full outer joins use a shuffle. The default broadcast budget is 1 MiB.
Set `spark.sql.autoBroadcastJoinThreshold` in `SparkConf` to a byte limit
or use `-1` to force shuffle joins. Selection checks both an in-memory
estimate and the serialized size of the index.
Semi and anti joins broadcast distinct keys and send only keys through the
shuffle. Workers use a bounded cache to reduce repeated keys within each
input partition.

After shuffle writes, Spark uses actual block sizes to combine small SQL
reducers and skip empty ones. For a skewed key it can split the larger side
by map output and read the smaller side for each split. Outer joins keep
unmatched rows unique by splitting only the preserved side. Full outer
joins keep each key together. Set
`spark.sql.adaptive.advisoryPartitionSizeInBytes` to tune the 4 MiB target
or use `0` for fixed shuffle reads. Explicit RDD partition counts stay fixed.

Workers group matching keys and emit inner, outer, semi
or anti join results. The provider supports projected integer, bigint,
boolean and string columns with matching key types. Use `ORDER BY` to
specify result order across shuffle partitions. The SQL frontend handles
additional join predicates and explicit resource budgets locally.

## Set up SQL and worker requests

Choose the command for the entry point you use. Local SQL needs only
`spark-typescript` and `spark-sql`.

| Import | Install |
| --- | --- |
| `spark-typescript/sql` | `npm install spark-typescript spark-sql` |
| `spark-typescript/connect` | `npm install spark-typescript spark-sql ts-spark-connector arrow-typescript` |
| `spark-typescript/thrift` | `npm install spark-typescript spark-sql hive-driver` |

Check the selected adapter before connecting to a server. For Spark Connect, run

```sh
node --input-type=module -e "await import('spark-typescript/connect')"
```

For Thrift, check both the adapter and its runtime driver. TypeScript also
uses the driver's declarations.

```sh
node --input-type=module -e "await import('spark-typescript/thrift'); await import('hive-driver')"
```

The worker accepts request bodies up to 64 MiB by default. For an 8 MiB
ingress budget, set `maxRequestBytes: 8 * 1024 * 1024` on the worker server.
Size shuffle responses separately with `maxResponseBytes`.

## Resource cleanup

Use `await using` with `SparkContext` to call `stop()` on scope exit. Use `await using`
with `SparkWorkerServer` to call `close()` on scope exit.

Keep the context in scope through the final action. Cleanup waits for the same shutdown
sequence as an explicit stop.

## Narrow caught errors

Import `isSparkError` from `spark-typescript` or `spark-typescript/errors`.
`isSparkError(error, 'TASK_FAILED')` narrows `error.code` to `'TASK_FAILED'`.
Pass several values to match any of them, or just `error` to match the class.

## Development

```sh
npm install
npm test
```

To verify a coordinated release locally, run `npm pack` in each of the
Spark SQL, Delta and Lance repositories. Pass the resulting archives to
the connector check from the Spark repository.

```sh
npm run test:connectors -- /path/to/spark-sql.tgz /path/to/delta-typescript.tgz /path/to/lance-typescript.tgz
```

The check packs Spark, installs all four packages in a temporary project,
type-checks the public reader APIs and exercises local and remote reads.

### Check a spill during aggregation

Set a small memory limit for `combineByKey` and follow the map-side combiners
through a spill. The tests verify partitioned reads and removal of temporary
files after collection.

```sh
npm run build
node --test test/combine-spill.test.mjs
```

## License

Apache-2.0. See [LICENSE](LICENSE).

[lh-pkg]: https://www.npmjs.com/package/spark-typescript
[lh-hub]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs
