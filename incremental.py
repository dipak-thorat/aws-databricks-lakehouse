"""Single-writer Delta refresh. Keep CDF until the next successful checkpoint."""


def refresh(spark, source, gold, marks, fail=False):
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    live = DeltaTable.forName(spark, source)
    version = live.history(1).first().version
    detail = live.detail().first()
    identity = detail.id

    def read_delta(**options):
        reader = spark.read.format("delta").options(**options)
        # Local Spark uses the file provider so version and CDF options reach Delta.
        # Managed UC tables must be addressed through the catalog.
        if detail.location.startswith("file:"):
            return reader.load(detail.location)
        return reader.table(source)

    state = spark.table(marks).first() if spark.catalog.tableExists(marks) else None
    previous = state.version if state and state.source_id == identity else None
    current = read_delta(versionAsOf=version)
    keys = ["customer_id", "business_date", "currency"]
    eligible = current.where("status='SUCCESS' AND kind='DEBIT'")
    match = " AND ".join("t." + k + "=s." + k for k in keys)
    exists = spark.catalog.tableExists(gold)
    if previous is None or not exists or previous > version:
        report = eligible.groupBy(*keys).agg(
            F.count("*").alias("transactions"), F.sum("amount").alias("spending_cents"))
        if not exists:
            report.write.format("delta").saveAsTable(gold)
        else:
            # Only a complete snapshot can safely remove all missing keys.
            (DeltaTable.forName(spark, gold).alias("t")
             .merge(report.alias("s"), match)
             .whenMatchedUpdateAll().whenNotMatchedInsertAll()
             .whenNotMatchedBySourceDelete().execute())
    elif previous < version:
        changes = read_delta(readChangeFeed="true", startingVersion=previous + 1,
                             endingVersion=version)
        if "_change_type" not in changes.columns:
            raise RuntimeError("Delta change feed missing. Progress unchanged.")
        changed = changes.select(*keys).distinct()
        totals = (eligible.join(changed, keys, "left_semi").groupBy(*keys)
                  .agg(F.count("*").alias("transactions"), F.sum("amount").alias("spending_cents")))
        patch = changed.join(totals, keys, "left")
        (DeltaTable.forName(spark, gold).alias("t").merge(patch.alias("s"), match)
         .whenMatchedDelete(condition="s.transactions IS NULL")
         .whenMatchedUpdateAll().whenNotMatchedInsertAll(condition="s.transactions IS NOT NULL").execute())
    else:
        return
    if fail:
        raise RuntimeError("after Gold write")
    progress = spark.createDataFrame([(identity, version)], "source_id string, version long")
    if state is None and not spark.catalog.tableExists(marks):
        progress.write.format("delta").saveAsTable(marks)
    else:
        # The dedicated progress table has one row and a single writer.
        (DeltaTable.forName(spark, marks).alias("t").merge(progress.alias("s"), "true")
         .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())


def validate_rescue(columns, has_rescued):
    if "_rescued_data" in columns and has_rescued:
        raise ValueError("schema drift in Bronze, review rescued data before publication")


def patch_report(before, after, report):
    """Local oracle for preimages, postimages and disappearing groups."""
    def group(row):
        return row[:3]

    dirty = {group(snapshot[k]) for k in before.keys() | after.keys()
             if before.get(k) != after.get(k) for snapshot in (before, after) if k in snapshot}
    updated = {k: v for k, v in report.items() if k not in dirty}
    for row in after.values():
        key = group(row)
        if key in dirty and row[3:5] == ("SUCCESS", "DEBIT"):
            count, cents = updated.get(key, (0, 0))
            updated[key] = count + 1, cents + row[5]
    return updated, dirty
