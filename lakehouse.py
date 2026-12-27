"""Databricks job entry point. Use a dedicated catalog and one concurrent writer."""
import re
from spark_job import F, FIELDS, transform


def run(spark, catalog, source, state):
    if not re.fullmatch("[A-Za-z][A-Za-z0-9_]*", catalog):
        raise ValueError("invalid catalog")
    bronze = catalog + ".bronze.transactions"
    target = catalog + ".silver.transactions"
    raw = (spark.readStream.format("cloudFiles").option("cloudFiles.format", "csv")
           .option("header", True).option("cloudFiles.schemaLocation", state + "/schema")
           .option("rescuedDataColumn", "_rescued_data")
           .schema(", ".join(k + " STRING" for k in FIELDS)).load(source)
           .withColumn("source_file", F.col("_metadata.file_path")))
    (raw.writeStream.format("delta").option("checkpointLocation", state + "/bronze")
     .trigger(availableNow=True).toTable(bronze).awaitTermination())
    history = spark.table(bronze)
    if "_rescued_data" in history.columns and history.where("_rescued_data IS NOT NULL").take(1):
        raise ValueError("schema drift in Bronze, review rescued data before publication")
    latest, _, rejected = transform(spark, history, {})
    rejected.write.format("delta").mode("overwrite").saveAsTable(catalog + ".bronze.rejected")
    if not spark.catalog.tableExists(target):
        latest.limit(0).write.format("delta").saveAsTable(target)
    merge_latest(spark, latest, target)
    spark.table(target).createOrReplaceTempView("silver")
    from spark_job import ROOT
    spark.sql(f"CREATE OR REPLACE TABLE {catalog}.gold.daily USING DELTA AS " +
              (ROOT / "gold.sql").read_text())


def merge_latest(spark, latest, target):
    """Apply one row per key to an initialized Delta table."""
    from delta.tables import DeltaTable
    (DeltaTable.forName(spark, target).alias("t")
     .merge(latest.alias("s"), "s.transaction_id=t.transaction_id")
     .whenMatchedUpdateAll(condition="s.modified>t.modified OR (s.modified=t.modified AND s.seq>t.seq)")
     .whenNotMatchedInsertAll().execute())
