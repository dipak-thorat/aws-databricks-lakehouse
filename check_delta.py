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
        from incremental import refresh
        src = "cdf_source"
        cols = "customer_id string, business_date string, currency string, status string, kind string, amount long"
        data = [("C1", "2026-01-01", "INR", "SUCCESS", "DEBIT", 5000000)]
        spark.createDataFrame(data, cols).write.format("delta").option("delta.enableChangeDataFeed", "true").saveAsTable(src)
        refresh(spark, src, "daily", "bootstrap_marks")
        # Simulate a successful initial Gold write with a missing progress table.
        refresh(spark, src, "daily", "marks")
        if spark.table("daily").count() != 1 or spark.table("marks").count() != 1:
            raise AssertionError("bootstrap recovery duplicated data")
        prior = spark.table("marks").first().version
        spark.sql("UPDATE cdf_source SET currency='USD', amount=1025")
        try:
            refresh(spark, src, "daily", "marks", fail=True)
        except RuntimeError as exc:
            if str(exc) != "after Gold write":
                raise
        else:
            raise AssertionError("missing injected failure")
        if spark.table("marks").first().version != prior:
            raise AssertionError("progress advanced on failure")
        refresh(spark, src, "daily", "marks")
        if spark.table("marks").count() != 1 or spark.table("marks").first().version <= prior:
            raise AssertionError("expected one advanced checkpoint")
        spark.table(src).createOrReplaceTempView("silver")
        baseline = spark.sql(Path("gold.sql").read_text())
        if baseline.collect() != spark.table("daily").collect() or baseline.first().currency != "USD":
            raise AssertionError("CDF replay differs from full aggregation")
        spark.sql("DELETE FROM cdf_source")
        refresh(spark, src, "daily", "marks")
        if spark.table("daily").count():
            raise AssertionError("obsolete group retained")
        # Exercise the same availableNow checkpoint pattern with local files.
        landing = Path(temp) / "landing"
        landing.mkdir()
        target_dir = str(Path(temp) / "bronze")
        checkpoint = str(Path(temp) / "progress")

        def consume():
            batch = spark.readStream.schema("id long").json(str(landing))
            (batch.writeStream.format("delta").option("checkpointLocation", checkpoint)
             .trigger(availableNow=True).start(target_dir).awaitTermination())

        (landing / "first.json").write_text('{"id":1}\n')
        consume()
        (landing / "second.json").write_text('{"id":2}\n')
        consume()
        consume()
        if sorted(row.id for row in spark.read.format("delta").load(target_dir).collect()) != [1, 2]:
            raise AssertionError("file checkpoint replay")
    finally:
        spark.stop()
