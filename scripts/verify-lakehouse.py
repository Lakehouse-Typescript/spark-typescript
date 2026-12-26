"""Check the generated tables with the matching Apache Spark connector."""
import argparse
from pathlib import Path

from pyspark.sql import SparkSession

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("format", choices=["delta", "iceberg", "hudi", "parquet"])
parser.add_argument("directory", type=Path)
parser.add_argument("--jars", help="Comma-separated connector jar paths")
parser.add_argument("--write-back", action="store_true", help="Also create a JVM reference table")
args = parser.parse_args()
directory = args.directory.resolve()
builder = (
    SparkSession.builder.master("local[2]")
    .appName("Local table checks")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.sql.warehouse.dir", str(directory / "warehouse"))
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
)
if args.jars:
    builder = builder.config("spark.jars", args.jars)
if args.format == "iceberg":
    builder = (
        builder.config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", (directory / "jvm").as_uri())
    )
if args.format == "delta":
    builder = (
        builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.snapshotPartitions", "2")
    )

spark = builder.getOrCreate()
try:
    spark.sparkContext.setLogLevel("ERROR")
    rows = spark.read.format(args.format).load(str(directory / args.format))
    stats = rows.selectExpr(
        "count(*)", "count(distinct id)", "min(id)", "max(id)", "sum(id)",
        "sum(case when city = (case when id%2=0 then '東京' else 'Hà Nội' end) then 0 else 1 end)",
    ).first()
    expected = (10001, 10001, 0, 10000, 50005000, 0)
    if tuple(stats) != expected:
        raise AssertionError(f"{args.format} expected {expected}, got {tuple(stats)}")
    print(args.format, tuple(stats), flush=True)
    if args.write_back:
        reference = spark.range(10001, numPartitions=2).selectExpr(
            "id", "case when id%2=0 then '東京' else 'Hà Nội' end as city",
        )
        writer = reference.write.format(args.format).mode("errorifexists")
        if args.format == "hudi":
            writer = writer.options(**{
                "hoodie.table.name": "cities",
                "hoodie.datasource.write.recordkey.field": "id",
                "hoodie.datasource.write.operation": "bulk_insert",
                "hoodie.datasource.write.keygenerator.class":
                    "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
                "hoodie.metadata.enable": "false",
                "hoodie.bulk_insert.shuffle.parallelism": "2",
            })
        if args.format == "iceberg":
            reference.writeTo("local.reference.iceberg").using("iceberg").create()
        else:
            writer.save(str(directory / "jvm" / args.format))
finally:
    spark.stop()
