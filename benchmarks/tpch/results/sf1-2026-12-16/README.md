# SF1 results, 16 December 2026

The pooled TypeScript score was **30.969s** and the JVM Spark score was
**51.793s**. TypeScript was **1.67×** faster by the suite score, with a faster
median on **18 of 22** queries. Both engines matched the reference on every query.

Each score sums the 22 query medians. Each median pools nine measured samples
from three independent sessions, with one warmup per session.

| Session | TypeScript | JVM Spark |
| --- | ---: | ---: |
| 1 | 49.841s | 68.091s |
| 2 | 34.709s | 101.620s |
| 3 | 26.265s | 49.082s |
| Pooled | 30.969s | 51.793s |

The [TypeScript samples](typescript-1.json) and [JVM samples](spark-1.json)
include the query and snapshot fingerprints. The other sessions are in
[TypeScript 2](typescript-2.json), [TypeScript 3](typescript-3.json),
[Spark 2](spark-2.json), and [Spark 3](spark-3.json).

The host used an Intel Core i9-12900HK with CPU affinity `0-7`. The runs used
Node 24.16.0, Java 21, Spark 4.1.3, Iceberg Spark runtime 1.12.0, and DuckDB
2.0.1 for reference results. Spark used `local[8]`, a 4 GiB driver heap,
16 shuffle partitions, and adaptive execution. The JVM collector timed SQL
planning and collection. Node used a 4096 MiB old-space limit per isolate and
`--working-memory-mib unlimited` for the SQL engine. The host was shared and
timings varied across sessions.

The runs used the local working trees based on `8059b948` for Spark TypeScript,
`269021fc` for Spark SQL, and `896577df` for Iceberg TypeScript.

```sh
R=benchmarks/tpch/results/sf1-2026-12-16
node benchmarks/tpch/compare.mjs "$R/typescript-1.json" "$R/spark-1.json" \
  --typescript-repeat "$R/typescript-2.json" --typescript-repeat "$R/typescript-3.json" \
  --spark-repeat "$R/spark-2.json" --spark-repeat "$R/spark-3.json"
```
