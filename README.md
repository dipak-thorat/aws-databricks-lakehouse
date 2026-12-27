# Corrected spending with Databricks Delta on AWS

[![CI](https://github.com/thoratdataengineer-gif/aws-databricks-lakehouse/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/thoratdataengineer-gif/aws-databricks-lakehouse/actions/workflows/ci.yml)

**[Project flow and worked example](PROJECT_FLOW.md)** · Follow transaction 1001 from an S3 file to a corrected daily Delta report.

Track late corrections in an append-only transaction feed. The final report contains a single INR debit of 60,000.00 and one USD debit of 10.25. Moving an event between groups removes the old contribution.

## Detailed workflow

Follow the numbered steps down each panel. Side branches show controls, exceptions and recovery. The architecture describes the intended deployment. Sample results use synthetic records.

### 1. Ingest S3 files with Auto Loader

[![Ingest S3 files with Auto Loader, steps 1 to 5](workflow-1.svg)](workflow-1.svg)

[Open full size](workflow-1.svg) · [Read the code](lakehouse.py)

### 2. Select the latest transaction

[![Select the latest transaction, steps 6 to 10](workflow-2.svg)](workflow-2.svg)

[Open full size](workflow-2.svg) · [Read the code](spark_job.py)

### 3. Rebuild and check daily spending

[![Rebuild and check daily spending, steps 11 to 15](workflow-3.svg)](workflow-3.svg)

[Open full size](workflow-3.svg) · [Read the code](gold.sql)

## Performance and operations

[100,000-row SQL comparison](evidence/README.md) · [Query plans and raw trials](evidence/benchmark.json) · [Terraform monitoring](infra/README.md)

The CI benchmark compares the results of both query plans on each trial. Open the Spark job summary for task counts and shuffle metrics. The monitoring configuration is validated separately from a live deployment.

## Reproduce the result

Run from the repository root with Python 3.11 and synthetic data. No cloud account is required for the local runner.

```bash
python -m unittest -v
python pipeline.py
python pipeline.py
```

The second run prints replay for each input and preserves the report in report.db. Inspect the bronze, batches, versions, silver and gold objects in SQLite. The audit tuple gives input rows, newly recorded versions, rejects and repeated versions. Use `python pipeline.py data/full.csv` in a fresh checkout to inspect the initial state before processing data/changes.csv. See [sample output](example.txt).

## Correctness and recovery

* Input uses the exact CSV header in data/full.csv. Use canonical UTC timestamps and numeric sequences. Monetary columns use integer minor units internally. The sample expects two decimal places.
* A file digest protects against repeated delivery. The version ledger retains older corrections. Conflicting payloads at the same key, time and sequence stop the batch. A later valid timestamp wins, followed by numeric sequence.
* The SQLite runner commits each file atomically. Missing or extra CSV fields roll back the local file. Rows with the correct shape but invalid values are quarantined with reasons. An entirely invalid file rolls back. The Spark job checks the combined history and writes rejected rows separately.
* Both paths share contract.py, silver.sql and gold.sql. CI runs the local suite and compares Spark results to SQLite with Java 17, Python 3.11 and PySpark 3.5.6. Run `python check_spark.py` with those dependencies to reproduce the comparison.

## Databricks runbook

Configure a dedicated Unity Catalog catalog with bronze, silver and gold schemas. Grant read access to the source and write access to a separate checkpoint location. Use a classic cluster with Python UDF support and a single concurrent job. Keep contract.py, spark_job.py and the SQL files beside lakehouse.py in a Git folder. Call from a notebook with approved paths.

```python
from lakehouse import run
run(spark, "finance_demo", source_uri, checkpoint_uri)
```

Auto Loader appends new CSV files to Bronze with source paths. Keep the checkpoint across retries. Review rescued data before continuing after schema drift. The job validates all retained history and merges newer versions into Silver. It rebuilds Gold from the committed Silver state. Delta transactions apply to individual tables. If Gold fails after Silver, retry the job and check the report before downstream use. The full history scan is intentional for small demonstrations. At scale, maintain a version ledger and refresh both old and new grouping keys.

## Scope

This is an independent portfolio implementation using fictional data. Cloud adapters require separately provisioned resources and environment testing. Use isolated storage, scoped roles and encryption. Keep secrets and real records out of Git. The feed supports inserts and corrections. Source deletions require a separate tombstone contract.

## Delta replay test

Run `python check_delta.py` with Java 17, PySpark 3.5.6 and delta-spark 3.3.2. It exercises the Silver merge with a correction, a sequence tie-break, replay and stale input. Auto Loader and Unity Catalog require Databricks.
