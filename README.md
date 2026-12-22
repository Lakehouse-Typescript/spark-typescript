# spark-typescript

Build partitioned data pipelines in TypeScript with an API inspired by Apache
Spark's RDD model. Transformations build lazy lineage, and actions evaluate it
across local or remote workers.

[Quick start](#quick-start) · [Guides](docs/index.md) · [Development](#development) · [License](LICENSE)

## Quick start

```sh
npm install spark-typescript
```

Create a local context and count words across three partitions:

```ts
import { SparkConf, SparkContext } from "spark-typescript";

const spark = new SparkContext(
  new SparkConf().setAppName("word-count").setMaster("local[4]"),
);

try {
  const counts = await spark
    .parallelize(["one two", "two three", "three three"], 3)
    .flatMap((line) => line.split(/\s+/))
    .mapToPair<string, number>((word) => [word, 1])
    .reduceByKey((left, right) => left + right)
    .collect();
  console.log(counts);
} finally {
  await spark.stop();
}
```

The [guide](docs/guide.md) covers remote workers, SQL and DataFrames, and
server-backed sessions. See the [documentation index](docs/index.md) for
examples by topic.

## Development

```sh
npm install
npm test
```

## License

Apache-2.0. See [LICENSE](LICENSE).
