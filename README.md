# Spark TypeScript — Distributed data pipelines and DataFrames

Process partitioned data with a Spark-inspired RDD API in Node.js. Run transformations locally or send work to remote executors. Use DataFrames to read Iceberg, Delta Lake, Parquet and Kafka.

Node.js 22.15+ · [`spark-typescript` on npm](https://www.npmjs.com/package/spark-typescript) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/spark-typescript/blob/main/FEATURES.md) · [DataFrame and SQL examples](https://github.com/Lakehouse-Typescript/spark-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

```sh
npm install spark-typescript
```

Save this as `example.mts` and run `node --experimental-strip-types example.mts`. It splits four lines across three partitions and counts the words.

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

Expect `one` once, `two` twice and `three` three times, in any order. The transformations build a plan. Calling `collect()` runs it and brings one count per key to the driver.

## Choose a reader

The word count uses `spark-typescript` alone. For files and tables, start with `SparkSession` from `spark-typescript/sql` and [install the reader for your data source](https://github.com/Lakehouse-Typescript/spark-typescript/blob/main/GUIDE.md#choose-a-reader).

[Iceberg catalogs](https://github.com/Lakehouse-Typescript/spark-typescript/blob/main/GUIDE.md#iceberg-catalogs) · [Delta Lake](https://github.com/Lakehouse-Typescript/spark-typescript/blob/main/GUIDE.md#delta-dataframes) · [Streaming](https://github.com/Lakehouse-Typescript/spark-typescript/blob/main/GUIDE.md#streaming-dataframes) · [SQL over RDD partitions](https://github.com/Lakehouse-Typescript/spark-typescript/blob/main/GUIDE.md#sql-over-rdd-partitions) · [Documentation](https://github.com/Lakehouse-Typescript/spark-typescript/blob/main/docs/index.md)
