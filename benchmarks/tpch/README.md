# TPC-H comparison

The local benchmark runs Spark TypeScript through `SparkSession.sql().collect()`
and Apache Spark through PySpark. Both engines read the same Iceberg snapshots
and validate every result against the DuckDB reference.

## Prepare the fixture

Use Node 24, DuckDB CLI with the TPC-H extension, Python with PySpark 4.1.3,
JDK 21, and the Iceberg Spark 4.1 runtime. The sibling `spark-sql` and
`iceberg-typescript` repositories provide the fixture builder and table API.
Set `OPEN` to their parent directory and `FIXTURE` to a local directory.

```sh
export OPEN=/path/to/OpenSource
export FIXTURE="$OPEN/spark/.benchmark/sf1"
export ICEBERG_TABLE_MODULE="$OPEN/iceberg-typescript/dist/entrypoints/table.js"
export SPARK_SQL_MODULE="$OPEN/spark-sql/dist/index.js"

cd "$OPEN/iceberg-typescript"
npm run build
cd "$OPEN/spark-sql"
npm run build
npm run tpch:prepare -- "$FIXTURE"
npm run tpch:register -- "$FIXTURE"
cd "$OPEN/spark"
npm run build
```

The fixture contains the 22 TPC-H queries, reference results, Parquet files,
and Iceberg metadata. The SF1 generator uses approximately 600 MB of disk.
The Iceberg runtime JAR is published as
`org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0`.

## Run both engines

Choose the same CPU affinity for both processes and set Spark's local worker
count to match. The following example uses eight CPUs. Set `SPARK_HOME` to the
Spark installation and `ICEBERG_JAR` to the downloaded runtime JAR.

```sh
export ICEBERG_JAR=/path/to/iceberg-spark-runtime-4.1_2.13-1.12.0.jar
export SPARK_HOME=/path/to/spark
export COLLECTOR_DIR="$OPEN/spark/.benchmark/collector"
mkdir -p "$COLLECTOR_DIR/classes"
javac -proc:none --release 17 -cp "$SPARK_HOME/jars/*" \
  -d "$COLLECTOR_DIR/classes" benchmarks/tpch/SparkCollector.java
jar cf "$COLLECTOR_DIR/collector.jar" -C "$COLLECTOR_DIR/classes" .

taskset -c 0-7 node benchmarks/tpch/run.mjs "$FIXTURE" \
  --warmup 1 --repeat 3 --working-memory-mib unlimited --report typescript.json

taskset -c 0-7 spark-submit --master 'local[8]' --driver-memory 4g \
  --jars "$ICEBERG_JAR,$COLLECTOR_DIR/collector.jar" --conf spark.ui.enabled=false \
  --conf spark.sql.session.timeZone=UTC --conf spark.sql.shuffle.partitions=16 \
  benchmarks/tpch/run-spark.py "$FIXTURE" \
  --jvm-collect --warmup 1 --repeat 3 --report spark.json

node benchmarks/tpch/compare.mjs typescript.json spark.json
```

Add `--per-query` to the comparison to require a faster median for every
query. Select query IDs after the fixture path for focused profiling. The
comparison requires all 22 queries.

For independent repetitions, run both engines again in the opposite order.
Combine the reports to calculate each median from all measured samples.

```sh
node benchmarks/tpch/compare.mjs typescript.json spark.json \
  --typescript-repeat typescript-repeat.json --spark-repeat spark-repeat.json
```

Each sample measures SQL planning and result collection. Table registration
and result validation run outside the timed section. Reports include input
hashes, snapshot fingerprints, individual samples, and medians. The suite
score is the sum of query medians. The JVM collector times planning and
collection inside Spark. Result conversion for validation runs after timing.
Omit `--jvm-collect` to measure the PySpark collector instead. The Spark runner
uses the equivalent comma-form substring syntax for Q22.

To exercise a local SQL build, set `SPARK_SQL_MODULE` to the absolute path
of its `dist/index.js`. The default uses the installed `spark-sql` peer.
`ICEBERG_TABLE_MODULE` selects the Iceberg build used by both fixture
registration and TypeScript queries.

The working-memory budget defaults to 2048 MiB for this benchmark. Trusted
local runs can use `--working-memory-mib unlimited` to enable execution paths
that use parallel partition workers. Record the selected setting with results.

The [SF1 results](results/sf1-2026-12-16/README.md) include three independent
runs per engine and their raw samples.
