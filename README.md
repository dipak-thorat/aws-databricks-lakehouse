# Corrected spending with Databricks Delta on AWS

[![CI](https://github.com/thoratdataengineer-gif/aws-databricks-lakehouse/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/thoratdataengineer-gif/aws-databricks-lakehouse/actions/workflows/ci.yml)

**[Project flow and worked example](PROJECT_FLOW.md)** · Follow transaction 1001 from an S3 file to a corrected daily Delta report.

Track late corrections in an append-only transaction feed. The final report contains a single INR debit of 60,000.00 and one USD debit of 10.25. Moving an event between groups removes the old contribution.

<!-- controls -->
**22 local tests passed** · [Failure and recovery example](PROJECT_FLOW.md#release-controls) · [Test code](test_controls.py)

How does a correction move between reporting groups? A change to 1001 affects just the INR group. The local comparison rebuilds both currency groups and checks that refreshing one gives the same answer. The second case moves a debit between currencies and removes the last debit. It checks both the old and new groups.

<!-- end controls -->

## Detailed workflow

[![AWS Databricks Lakehouse flowchart with decisions and recovery paths](workflow.svg)](workflow.svg)

[Open the full-size flowchart](workflow.svg) · [lakehouse.py](lakehouse.py) · [spark_job.py](spark_job.py) · [gold.sql](gold.sql)

Diamonds show decisions, cylinders show storage and dashed arrows show retry paths. This design uses synthetic examples. Managed cloud services require separate validation.

[Storage and consumers](PROJECT_FLOW.md#storage-and-consumers)

## Performance and operations

[100,000-row SQL comparison](evidence/README.md) · [Query plans and raw trials](evidence/benchmark.json) · [Terraform monitoring](infra/README.md)

The CI benchmark compares the results of both query plans on each trial. Open the Spark job summary for task counts and shuffle metrics. The monitoring configuration is validated separately from a live deployment.

## Reproduce the result

Run from the repository root with Python 3.11 and synthetic data. No cloud account is required for the local runner.

### Check the Gold report

Run this command from the repository root. It loads the synthetic files into a fresh SQLite database, prints Gold and tests the [walkthrough queries](PROJECT_FLOW.md). It does not change saved data.

```bash
python -u test_workflow_output.py
```

**Observed output**

```text
customer_id | business_date | currency | transactions | spending_cents
C1 | 2026-01-01 | INR | 1 | 6000000
C1 | 2026-01-01 | USD | 1 | 1025
.
----------------------------------------------------------------------
Ran 1 test in 0.003s

OK
```

<details>
<summary>Read the SQL and its result</summary>

```sql
SELECT * FROM gold ORDER BY customer_id, business_date, currency;
```

```text
customer_id | business_date | currency | transactions | spending_cents
C1 | 2026-01-01 | INR | 1 | 6000000
C1 | 2026-01-01 | USD | 1 | 1025
```

</details>

### Reproduce the local run

These results use a clean checkout and Python 3.12. Amounts in cents use two decimal places. Runtime varies. The cloud workflow above describes the deployment design.

Run the local suite, including the workflow output check

```bash
python -m unittest -v
```

**Observed output summary**

```text
Ran 22 tests in 0.043s

OK
```

Load both input files

```bash
python pipeline.py
```

**Observed output**

```text
data/full.csv (6, 4, 1, 1)
data/changes.csv (1, 1, 0, 0)
{"customer_id": "C1", "business_date": "2026-01-01", "currency": "INR", "transactions": 1, "spending_cents": 6000000}
{"customer_id": "C1", "business_date": "2026-01-01", "currency": "USD", "transactions": 1, "spending_cents": 1025}
```

Replay the same files

```bash
python pipeline.py
```

**Observed output**

```text
data/full.csv replay
data/changes.csv replay
{"customer_id": "C1", "business_date": "2026-01-01", "currency": "INR", "transactions": 1, "spending_cents": 6000000}
{"customer_id": "C1", "business_date": "2026-01-01", "currency": "USD", "transactions": 1, "spending_cents": 1025}
```

The second pipeline run prints replay for each input and preserves the report in report.db. Inspect the bronze, batches, versions, silver and gold objects in SQLite. The audit tuple gives input rows, newly recorded versions, rejects and repeated versions. Use `python pipeline.py data/full.csv` in a fresh checkout to inspect the initial state before processing data/changes.csv. See [sample output](example.txt).

## Correctness and recovery

* Input uses the exact CSV header in data/full.csv. Use canonical UTC timestamps and numeric sequences. Monetary columns use integer minor units internally. The sample expects two decimal places.
* A file digest protects against repeated delivery. The version ledger retains older corrections. Conflicting payloads at the same key, time and sequence stop the batch. A later valid timestamp wins, followed by numeric sequence.
* The SQLite runner commits each file atomically. Missing or extra CSV fields roll back the local file. Rows with the correct shape but invalid values are quarantined with reasons. An entirely invalid file rolls back. The Spark job checks the combined history and writes rejected rows separately.
* Both paths share contract.py, silver.sql and gold.sql. CI runs the local suite and compares Spark results to SQLite with Java 17, Python 3.11 and PySpark 3.5.6. Run `python check_spark.py` with those dependencies to reproduce the comparison.

## Databricks runbook

Configure a dedicated Unity Catalog catalog with bronze, silver and gold schemas. Grant read access to the source and write access to a separate checkpoint location. Use a classic cluster with Python UDF support and a single concurrent job. Keep contract.py, incremental.py, spark_job.py and the SQL files beside lakehouse.py in a Git folder. Call from a notebook with approved paths.

```python
from lakehouse import run
run(spark, "finance_demo", source_uri, checkpoint_uri)
```

Auto Loader appends new CSV files to Bronze with source paths. Keep the checkpoint across retries. Review rescued data before continuing after schema drift. The job validates all retained history and merges newer versions into Silver. It bootstraps Gold once, then uses Silver Change Data Feed (CDF) to refresh affected groups. Delta transactions apply to individual tables. If Gold fails after Silver, retry the job and check the report before downstream use. The full history scan is intentional for small demonstrations. The Bronze scan still checks historical conflicts. Gold refreshes both old and new grouping keys.

## Scope

This is an independent portfolio implementation using fictional data. Cloud adapters require separately provisioned resources and environment testing. Use isolated storage, scoped roles and encryption. Keep secrets and real records out of Git. The feed supports inserts and corrections. Source deletions require a separate tombstone contract.

## Delta replay test

Run `python check_delta.py` with Java 17, PySpark 3.5.6 and delta-spark 3.3.2. It exercises the Silver merge with a correction, a sequence tie-break, replay and stale input. Auto Loader and Unity Catalog require Databricks.
