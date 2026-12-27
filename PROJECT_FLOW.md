# Databricks on AWS | How a February correction changes January spending

[Overview](README.md) · [Databricks job](lakehouse.py) · [Spark transformation](spark_job.py) · [Data contract](contract.py)

**Reporting question.** Customer C1 has a debit dated January 1. The source sends a corrected value a month later. Can the pipeline repair the January report without counting both values?

**Expected result.** The synthetic files produce one January 1 debit of INR 60,000.00 and one of USD 10.25. Each currency has its own row. This walkthrough describes how the job would build those rows.

## 1. Separate file progress from record versions

[![AWS Databricks Lakehouse flowchart with decisions and recovery paths](workflow.svg)](workflow.svg)

[Open the full-size flowchart](workflow.svg) · [lakehouse.py](lakehouse.py) · [spark_job.py](spark_job.py) · [gold.sql](gold.sql)

Diamonds show decisions, cylinders show storage and dashed arrows show retry paths. This design uses synthetic examples. Managed cloud services require separate validation.

Run `python test_workflow_output.py` from the repository root to check the SQL results below against fresh synthetic data.

### Storage and consumers

Auto Loader tracks files. Delta MERGE chooses transaction versions. The local runner uses file digests and SQLite views. Four current IDs yield two successful debit groups. Replay leaves both currencies unchanged.

The job takes source, state and catalog as parameters. The example uses s3://demo-bucket/transactions/ as source. Unity Catalog resolves the physical locations of the named Delta tables.

| Handoff | Writer | Location and format | Reader and purpose |
|---|---|---|---|
| Landing | Transaction producer | source/full.csv and source/changes.csv · headered CSV in S3 | Databricks Auto Loader reads new files and records the source path. |
| Progress | Auto Loader and Structured Streaming | state/schema and state/bronze · schema metadata and checkpoint files | The next run resumes file discovery. This state tracks files, not transaction revisions. |
| Bronze | Auto Loader in availableNow mode | catalog.bronze.transactions · append-only Delta history | PySpark scans retained rows and stops if rescued fields indicate schema drift. |
| Rejects | PySpark validation | catalog.bronze.rejected · Delta overwrite | Review invalid rows and reasons. Conflicting versions stop the transform before publication. |
| Silver | silver.sql and Delta MERGE | catalog.silver.transactions · one Delta row per transaction_id | Spark opens the committed table as view silver. The newest modified time and sequence win. |
| Gold | gold.sql | catalog.gold.daily · replaced Delta table by customer, date and currency | An analyst can query successful debit counts and spending_cents. A corrected INR debit replaces 50,000 with 60,000. USD 10.25 remains separate. |

<details>
<summary>Read all 15 steps as text</summary>

1. **S3 landing zone** — Receive immutable transaction CSVs with a header. *Input* — The full file has six lines of data. A later file corrects debit 1001.
2. **Databricks job** — Start one writer with a Spark session and a dedicated catalog. *Setup* — Use separate Bronze, Silver and Gold schemas in Unity Catalog.
3. **Auto Loader** — Read CSVs with cloudFiles and an explicit string schema. *State* — Keep schema information in state/schema. Capture the source file path.
4. **Delta Bronze** — Append available files, then wait for availableNow to finish. *Checkpoint* — Reuse state/bronze on retries so the stream remembers processed files.
5. **Any rescued fields?** — Continue with the full Bronze history only when clean. *Yes • stop* — Review schema drift and repair the affected history before publishing.
6. **Normalize values** — Validate timestamps, keys, amounts and transaction fields. *Reject* — Send malformed records such as 1005 to the rejected data set.
7. **Remove exact repeats** — Collapse identical rows before comparing versions. *Example* — Two identical copies of 1001 become one candidate.
8. **Ambiguous version?** — Require one payload per ID, modification time and sequence. *Yes • stop* — Resolve conflicting values at the source. Empty valid history also stops the job.
9. **Rank each transaction** — Use ROW_NUMBER ordered by modified DESC, then seq DESC. *SQL* — silver.sql keeps rank 1. A higher sequence breaks a timestamp tie.
10. **Delta MERGE** — Insert unseen IDs and update only when the winner is newer. *Replay* — An identical replay or older update leaves the current debit unchanged.
11. **Read committed Silver** — Register the Delta target as the Spark SQL silver view. *Boundary* — Silver commits separately. A later report failure can leave Gold behind.
12. **Filter spending** — Include only successful debits in the spending calculation. *Excluded* — 1003 failed and 1004 is a credit. Both remain in Silver.
13. **Group by reporting key** — Sum integer cents by customer, business date and currency. *Correction* — A February update changes the January 1 debit from INR 50,000 to 60,000.
14. **Replace daily Gold** — Rebuild the table so obsolete reporting groups disappear. *Recovery* — If Gold fails, preserve the checkpoint and repeat from step 01 with one writer.
15. **Check the report** — Compare current debit totals separately for each currency. *Sample result* — For C1, one INR debit of 60,000.00 and one USD debit of 10.25 remain.

</details>

1. [lakehouse.py](lakehouse.py) requests the files currently available and waits for the stream to finish. The job stores schema information under `state/schema` and progress under `state/bronze`. Each Bronze row records its source file.
2. The job reads all Bronze history, including older files. A rescued field pauses publication for schema review. A malformed amount follows the row rejection path.
3. [The contract](contract.py) converts money into integer cents. Exact duplicate versions collapse. Two different payloads at the same transaction ID, modification time and sequence are ambiguous, so processing stops before selecting a winner.
4. [Silver SQL](silver.sql) orders each transaction by descending modification time and sequence. The conditional Delta merge applies only a newer version. The stream checkpoint controls file discovery while the merge controls transaction identity.
5. [Gold SQL](gold.sql) rebuilds daily spending from current Silver. A correction can change the date, customer, status or currency. Rebuilding removes obsolete groups as well as adding new ones.

## 2. Trace the sample files

| Source record | Silver decision | Spending effect |
|---|---|---|
| [Full file](data/full.csv), 1001 twice | Keep one identical version | INR 50,000.00 |
| 1002 | Keep successful debit | USD 10.25 |
| 1003 | Retain failed debit | Excluded |
| 1004 | Retain successful credit | Excluded |
| 1005 | Reject malformed amount | Excluded |
| [Correction](data/changes.csv), 1001 | Replace earlier version | INR increases by 10,000.00 |

The six original lines yield four current IDs. The correction changes one ID, so Silver still has four. The modification date moves from February 1 to February 2, 2026. The business date stays January 1.

## 3. Read the implementation

The following excerpt from [merge_latest](lakehouse.py) assumes one winner per key and an initialized target.

```python
from delta.tables import DeltaTable

(DeltaTable.forName(spark, target).alias("t")
 .merge(latest.alias("s"), "s.transaction_id=t.transaction_id")
 .whenMatchedUpdateAll(
     condition="s.modified>t.modified OR (s.modified=t.modified AND s.seq>t.seq)")
 .whenNotMatchedInsertAll().execute())
```

**Expected Delta effect** · Transaction 1001 becomes 6,000,000 cents. Replaying it does not add a second row. This excerpt requires a configured Spark session and was not run in the local SQLite check.

An identical replay satisfies neither update nor insert. This Spark SQL calculation uses the job's temporary `silver` view.

```sql
SELECT customer_id, business_date, currency,
       COUNT(*) AS transactions, SUM(amount) AS spending_cents
FROM silver
WHERE status = 'SUCCESS' AND kind = 'DEBIT'
GROUP BY customer_id, business_date, currency
ORDER BY currency;
```

**Observed SQLite output**

```text
customer_id | business_date | currency | transactions | spending_cents
C1 | 2026-01-01 | INR | 1 | 6000000
C1 | 2026-01-01 | USD | 1 | 1025
```


## 4. Recovery and monitoring plan

- **Schema drift.** Use `source_file` to locate the affected rows. Resolve the contract and repair the affected Bronze history under review. Adding a clean file alone leaves rescued rows in the scan.
- **Gold failure after Silver.** Retain the checkpoint and retry with a single writer. The next full history pass can rebuild Gold even when Auto Loader has no new files.
- **Performance.** Inspect the transaction window sort, shuffle size, Delta files scanned and daily aggregation. Track new file counts separately from history rows scanned. An incremental ingest can still incur a full transformation cost.

[Delta checks](check_delta.py) cover merge behavior. [Reference tests](test_pipeline.py) cover sample outcomes. [Infrastructure notes](infra/README.md) describe the intended environment. No live job metrics are assumed.
