# Session 11 — Delta Change Data Feed in Microsoft Fabric

**60 minutes · Fabric Lakehouse · PySpark notebook**

eComSphere’s Silver table has the latest orders. Gold already has a copy for reporting. One order arrives, one amount is corrected, and one order is deleted. **How can Gold pick up those changes without rebuilding the whole table?**

```mermaid
flowchart LR
    S["Silver order changes"] --> C["CDF for a version range"]
    C --> U["Insert or update Gold"]
    C --> D["Delete from Gold"]
```

| Minutes | What you’ll do |
|---|---|
| 0–8 | Compare the current table, time travel, and CDF |
| 8–20 | Create a CDF-enabled Silver table and seed Gold at a known version |
| 20–35 | Insert, update, and delete one order each |
| 35–45 | Read the change feed and explain its four rows |
| 45–55 | Apply the changes to Gold and replay the same batch |
| 55–60 | Compare results and answer three questions |

[Setup](#setup) · [Read the feed](#cell-5--read-the-change-feed) · [Update Gold](#cell-6--apply-the-changes-to-gold) · [FAQ](#faq)

## Three ways to read a Delta table

| Read | Question it answers | Order 1202 example |
|---|---|---|
| Current table | What is there now? | ₹450 |
| Time travel | What was there at a specific version? | ₹500 at the baseline version |
| Change Data Feed (CDF) | What changed over a range of versions? | An update with ₹500 before and ₹450 after |

**CDF is off by default.** Enable it on the Delta table whose changes you want to read. It captures supported writes from that point forward. For this lab, enable it on **Silver**, then use it to update **Gold**. Gold represents one current row per order.

---

## Setup

1. In your active **Fabric Trial** workspace, open a training Lakehouse or select **+ New item → Lakehouse** to create one.
2. In the Lakehouse ribbon, select **Analyze data with → Notebook → New**. Use **PySpark (Python)**.
3. Confirm your Lakehouse is pinned as the default in the notebook explorer. If you change the pin after Spark starts, restart the Spark session.
4. Paste each block into its own cell and run the cells in order. Cell 1 creates two lab tables with a fresh suffix. To repeat the entire lab, start at Cell 1 for a fresh pair.

### Cell 1 — Create Silver and initialize Gold

Enable CDF as a table property. Load Gold from the exact Silver version you record as the baseline.

```python
from uuid import uuid4
from delta.tables import DeltaTable

run_id = uuid4().hex[:8]
silver = f"s11_silver_orders_{run_id}"
gold = f"s11_gold_orders_{run_id}"

spark.sql(f"""
    CREATE TABLE {silver} (order_id INT, amount INT)
    USING DELTA
    TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")
spark.sql(f"INSERT INTO {silver} VALUES (1201, 300), (1202, 500), (1203, 200)")

baseline = DeltaTable.forName(spark, silver).history(1).first()["version"]
spark.sql(f"""
    CREATE TABLE {gold} USING DELTA AS
    SELECT order_id, amount FROM {silver} VERSION AS OF {baseline}
""")

print(f"Silver baseline version: {baseline}")
spark.table(gold).orderBy("order_id").show()
```

**Expected:** Baseline version **1** on a fresh run. Silver and Gold both start with these three rows.

| Order ID | Amount |
|---:|---:|
| 1201 | ₹300 |
| 1202 | ₹500 |
| 1203 | ₹200 |

---

## Make three changes in Silver

Each operation commits a new Silver version. Gold continues to show its baseline until Cell 6.

### Cell 2 — Insert order 1204

```python
spark.sql(f"INSERT INTO {silver} VALUES (1204, 600)")
spark.sql(f"SELECT * FROM {silver} WHERE order_id = 1204").show()
```

**Before → after:** Order **1204** was absent. It now appears with **₹600**.

### Cell 3 — Correct order 1202

```python
spark.sql(f"UPDATE {silver} SET amount = 450 WHERE order_id = 1202")
spark.sql(f"SELECT * FROM {silver} WHERE order_id = 1202").show()
```

**Before → after:** Order **1202** changes from **₹500 → ₹450**. Predict how many CDF rows this update will produce.

### Cell 4 — Delete order 1203

```python
spark.sql(f"DELETE FROM {silver} WHERE order_id = 1203")
spark.sql(f"SELECT * FROM {silver} WHERE order_id = 1203").show()
```

**Before → after:** Order **1203** had **₹200**. The current-table query now returns zero rows for that order. What amount do you expect to see in its delete event?

---

## Cell 5 — Read the change feed

Start at the version **after** the baseline. Set an ending version so the batch covers a fixed range. Both ends of the range are included.

```python
end_version = DeltaTable.forName(spark, silver).history(1).first()["version"]
start_version = baseline + 1

changes = (
    spark.read.format("delta")
    .option("readChangeFeed", "true")
    .option("startingVersion", start_version)
    .option("endingVersion", end_version)
    .table(silver)
)

print(f"Reading versions {start_version} through {end_version}")
changes.select(
    "_commit_version", "order_id", "amount", "_change_type"
).orderBy("_commit_version", "order_id", "_change_type").show(truncate=False)
```

**Expected:** Four feed rows for three Silver operations.

| Version on a fresh run | Order ID | Amount | Change type |
|---:|---:|---:|---|
| 2 | 1204 | ₹600 | `insert` |
| 3 | 1202 | ₹450 | `update_postimage` |
| 3 | 1202 | ₹500 | `update_preimage` |
| 4 | 1203 | ₹200 | `delete` |

`_commit_version` tells you when Delta committed the change. The display above sorts the two update rows alphabetically by change type. **Preimage means before and postimage means after**, regardless of display order.

---

## Cell 6 — Apply the changes to Gold

This lab has one effective change per order. Keep inserts, deletes, and update postimages. Save the old values for workloads that need them, such as calculating how much a daily sales total changed.

```python
gold_changes = (
    changes.where("_change_type IN ('insert', 'update_postimage', 'delete')")
    .select("order_id", "amount", "_change_type")
)
gold_changes.createOrReplaceTempView("s11_gold_changes")

merge_sql = f"""
    MERGE INTO {gold} AS target
    USING s11_gold_changes AS source
    ON target.order_id = source.order_id
    WHEN MATCHED AND source._change_type = 'delete' THEN DELETE
    WHEN MATCHED AND source._change_type <> 'delete'
        THEN UPDATE SET amount = source.amount
    WHEN NOT MATCHED AND source._change_type <> 'delete'
        THEN INSERT (order_id, amount) VALUES (source.order_id, source.amount)
"""
spark.sql(merge_sql).collect()
spark.table(gold).orderBy("order_id").show()
```

| Order ID | Gold before | Gold after |
|---:|---:|---:|
| 1201 | ₹300 | ₹300 |
| 1202 | ₹500 | ₹450 |
| 1203 | ₹200 | Absent |
| 1204 | Absent | ₹600 |

### Cell 7 — Replay the same batch

Imagine Gold was written successfully and the job stopped before it could save its progress. Apply the same batch again.

```python
spark.sql(merge_sql).collect()
spark.table(gold).orderBy("order_id").show()
print(f"After success, save {end_version} as the last processed version.")
print(f"Next batch starts at {end_version + 1} when that version exists.")
```

**Expected:** Still three rows, with amounts **₹300, ₹450, ₹600** for orders **1201, 1202, 1204**. The write is **idempotent** for this replay. In a scheduled pipeline, store the last processed version durably after the Gold write succeeds. This lab prints that value.

```mermaid
flowchart LR
    R["Read a fixed range"] --> W["Write Gold"]
    W -->|Success| P["Save ending version"]
    W -->|Retry needed| R
```

---

## Check your understanding

1. Why did three Silver operations produce four CDF rows?
2. If Gold processed through version 4, where should the next batch start?
3. Why is setting an amount to ₹450 safe to replay, while subtracting ₹50 from a total can be unsafe?

## FAQ

**1. Can CDF backfill the changes that happened before I enabled it?**  
No. Start a new consumer from a snapshot at version `V`, then read the feed from `V + 1`. If older snapshots are still readable, comparing them can recover the differences between those snapshots.

**2. Where are the changes stored?**  
Delta uses the existing `_delta_log`. It can use an ordinary `add` entry for a simple insert. When Delta writes a separate change file under `_change_data`, a `cdc` entry in the same commit log points to it. `OPTIMIZE` reorganizes files without emitting row-level changes.

**3. What if one order changes twice in the batch?**  
CDF returns the changes from both commits. For a current-state target, choose one effective event per order before merging. For this lab’s stable order IDs, discard update preimages and pick the latest remaining event by commit version, including a delete if it was last. If multiple events for a key share a version, use a trusted tie-breaker or read the final state of that key from the ending snapshot.

**4. What if the old events I need are gone after `VACUUM`?**  
Use an archived copy if you need to replay the events. For a current-state target, rebuild from a known Silver snapshot and resume after that version.

**5. How would Gold update a daily total if an order goes from ₹500 to ₹450?**  
The total drops by ₹50 if the order still qualifies and stays on the same day. One retry-safe pattern is to identify affected days from the old and new values, recompute those days from Silver at the batch’s ending version, and replace their Gold totals. If the date changes, refresh both days.

**6. Could we use this in Bronze too?**  
Yes. If Bronze already appends one event per MySQL change, the consumer can read those new events directly. A MySQL delete stored as a new Bronze event appears to Delta as a Bronze insert. The event payload tells you what happened in MySQL.

## References

- [Microsoft Learn — Use change data feed with Delta tables](https://learn.microsoft.com/en-us/fabric/data-engineering/delta-lake-change-data-feed)
- [Microsoft Learn — Use time travel with Delta tables](https://learn.microsoft.com/en-us/fabric/data-engineering/delta-lake-time-travel)
- [Microsoft Learn — Navigate the Fabric Lakehouse explorer](https://learn.microsoft.com/en-us/fabric/data-engineering/navigate-lakehouse-explorer)
- [Delta Lake protocol — Add CDC File](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#add-cdc-file)
