"""Exercise the production merge expression against a temporary Delta warehouse."""
import tempfile
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from lakehouse import merge_latest

with tempfile.TemporaryDirectory() as temp:
    builder = (SparkSession.builder.master("local[2]").appName("CorrectionReplay")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.warehouse.dir", Path(temp).as_uri())
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.databricks.delta.snapshotPartitions", "2"))
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    try:
        spark.sparkContext.setLogLevel("ERROR")
        table = "demo_transactions"
        schema = "transaction_id STRING, modified STRING, seq BIGINT, amount BIGINT"
        spark.createDataFrame([], schema).write.format("delta").saveAsTable(table)
        for stamp, seq, cents, expected in [
                ("2026-01-01", 1, 5000000, 5000000),
                ("2026-01-02", 1, 5500000, 5500000),
                ("2026-01-02", 2, 6000000, 6000000),
                ("2026-01-02", 2, 6000000, 6000000),
                ("2026-01-01", 3, 5000000, 6000000)]:
            incoming = spark.createDataFrame([("1001", stamp, seq, cents)], schema)
            merge_latest(spark, incoming, table)
            actual = [r.amount for r in spark.table(table).collect()]
            if actual != [expected]:
                raise AssertionError((stamp, seq, actual))
    finally:
        spark.stop()
