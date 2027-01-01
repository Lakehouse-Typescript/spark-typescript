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
