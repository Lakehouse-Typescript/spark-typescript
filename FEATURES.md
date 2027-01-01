# Spark TypeScript features

[Project overview](README.md) · [Quick start](README.md#quick-start) · [Guide](GUIDE.md)

## Build partitioned pipelines

- Use `SparkContext` to split input across partitions and describe transformations as lazy operations.
- Evaluate the pipeline with an action on local or remote workers.

## Query DataFrames

- Turn RDD partitions into a DataFrame with `SparkSession.createDataFrame` and query them with SQL.
- Add readers for Parquet, Iceberg, Delta, Lance or Kafka as your pipeline needs them.
- Read projected Lance columns with exact 64-bit integers and nanosecond timestamps.

## Choose a processing unit

- Read individual rows with `toLocalIterator` or access column vectors with `toColumnBatches`.
- Filter a batch by position and project columns while reusing the original buffers.

[Quick start](README.md#quick-start) · [Choose a reader](README.md#choose-a-reader) · [Embedded execution](GUIDE.md#embedded-execution) · [Streaming DataFrames](GUIDE.md#streaming-dataframes) · [SQL over RDD partitions](GUIDE.md#sql-over-rdd-partitions)
