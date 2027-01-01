# Spark TypeScript

Process data in parallel on your machine or on remote executors. In Node.js, use Spark-style RDDs to transform partitioned data or DataFrames to read Iceberg, Delta Lake, Parquet and Kafka.

Node.js 22.15+ · [`spark-typescript` on npm](https://www.npmjs.com/package/spark-typescript) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [Read a table from two engines](#read-a-table-from-two-engines) · [Features](https://github.com/Lakehouse-Typescript/spark-typescript/blob/main/FEATURES.md) · [DataFrame and SQL examples](https://github.com/Lakehouse-Typescript/spark-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Count words across three partitions and combine the results.

```sh
npm install spark-typescript
```

Save this as `example.mts` and run `node --experimental-strip-types example.mts`.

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

You’ll get these three pairs. Their order can vary.

```text
[ [ 'one', 1 ], [ 'two', 2 ], [ 'three', 3 ] ]
```

`flatMap` splits the lines into words. `mapToPair` gives each occurrence a count of one, and `reduceByKey` adds the counts for matching words. Calling `collect()` runs the plan and returns the totals to the driver.

## Choose a reader

The word count uses `spark-typescript` alone. For files and tables, start with `SparkSession` from `spark-typescript/sql` and [install the reader for your data source](https://github.com/Lakehouse-Typescript/spark-typescript/blob/main/GUIDE.md#choose-a-reader).

## Read a table from two engines

Use the [Delta and Iceberg example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/delta-spark-iceberg.md) to select the European order with Spark and read both order IDs through an Iceberg mirror. The filter belongs to the query and leaves both source rows available.

[Iceberg catalogs](https://github.com/Lakehouse-Typescript/spark-typescript/blob/main/GUIDE.md#iceberg-catalogs) · [Delta Lake](https://github.com/Lakehouse-Typescript/spark-typescript/blob/main/GUIDE.md#delta-dataframes) · [Streaming](https://github.com/Lakehouse-Typescript/spark-typescript/blob/main/GUIDE.md#streaming-dataframes) · [SQL over RDD partitions](https://github.com/Lakehouse-Typescript/spark-typescript/blob/main/GUIDE.md#sql-over-rdd-partitions) · [Documentation](https://github.com/Lakehouse-Typescript/spark-typescript/blob/main/docs/index.md)

## Run the example locally

From the repository root, run `npm run demo` after installing dependencies to try the [local example](examples/quickstart.mts). The counts for `one`, `two` and `three` are 1, 2 and 3.

## Install from source

Run these commands from the repository root to test the package in a temporary project. The final command prints `SparkConf`, confirming that the installed package exports it.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
(cd "$app" && node --input-type=module -e "import { SparkConf } from 'spark-typescript'; console.log(SparkConf.name)")
```
