# Databricks on AWS | How a February correction changes January spending

[Overview](README.md) · [Databricks job](lakehouse.py) · [Spark transformation](spark_job.py) · [Data contract](contract.py)

**Reporting question.** Customer C1 has a debit dated January 1. The source sends a corrected value a month later. Can the pipeline repair the January report without counting both values?

**Expected result.** The synthetic files produce one January 1 debit of INR 60,000.00 and one of USD 10.25. Each currency has its own row. This walkthrough describes how the job would build those rows.

## 1. Separate file progress from record versions

```mermaid
flowchart TD
    A["S3 CSV files"] --> B["Auto Loader availableNow"]
    S["Schema and checkpoint paths"] --> B
    B --> C["Bronze Delta with source file"]
    C --> D{"Rescued fields present?"}
    D -->|Yes| E["Pause for schema review"]
    D -->|No| F["Validate complete history"]
    F -->|Malformed| G["Rejected Delta rows"]
    F -->|Conflicting version| H["Stop publication"]
    F -->|Accepted| I["Rank versions by transaction ID"]
    I --> J["Conditional Silver merge"]
    J --> K["Rebuild Gold by customer, day and currency"]
```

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

An identical replay satisfies neither update nor insert. This Spark SQL calculation uses the job's temporary `silver` view.

```sql
SELECT customer_id, business_date, currency,
       COUNT(*) AS transactions, SUM(amount) AS spending_cents
FROM silver
WHERE status = 'SUCCESS' AND kind = 'DEBIT'
GROUP BY customer_id, business_date, currency
ORDER BY currency;
```

| Customer | Day | Currency | Transactions | Spending in cents |
|---|---|---|---:|---:|
| C1 | 2026-01-01 | INR | 1 | 6000000 |
| C1 | 2026-01-01 | USD | 1 | 1025 |

## 4. Recovery and monitoring plan

- **Schema drift.** Use `source_file` to locate the affected rows. Resolve the contract and repair the affected Bronze history under review. Adding a clean file alone leaves rescued rows in the scan.
- **Gold failure after Silver.** Retain the checkpoint and retry with a single writer. The next full history pass can rebuild Gold even when Auto Loader has no new files.
- **Performance.** Inspect the transaction window sort, shuffle size, Delta files scanned and daily aggregation. Track new file counts separately from history rows scanned. An incremental ingest can still incur a full transformation cost.

[Delta checks](check_delta.py) cover merge behavior. [Reference tests](test_pipeline.py) cover sample outcomes. [Infrastructure notes](infra/README.md) describe the intended environment. No live job metrics are assumed.
