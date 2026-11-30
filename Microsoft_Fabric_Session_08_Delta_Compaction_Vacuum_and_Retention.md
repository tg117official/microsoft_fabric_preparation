# Session 8 — Delta Compaction, VACUUM, and Retention

eComSphere receives a few orders at a time. The orders are correct, but each small write can leave another file for readers to open. How do you reduce the file count and keep enough history for recovery?

## What we’ll cover

- **Active file.** A Parquet file the current table version uses.
- **Compaction.** Combine several small files into fewer, larger files while keeping the same rows.
- **OPTIMIZE.** The Spark command you can run to compact Delta files.
- **Retention.** How long Delta keeps an obsolete file before cleanup can remove it.
- **VACUUM.** Check for obsolete files old enough to delete and remove them when a cleanup run executes.
- **Time travel.** Read an earlier table version while the log and data files it needs are available.

| Minutes | What you’ll do |
|---|---|
| 0–12 | Learn which files qualify for compaction and when it runs. |
| 12–25 | Set up the notebook, create four small files, and run `OPTIMIZE`. |
| 25–37 | Check what changed and inspect the table’s file-size and retention settings. |
| 37–52 | Read the older version, check retention, and preview cleanup in Spark. |
| 52–60 | Review the retention timeline and answer three questions. |

## How Delta decides which files to compact

### 1. Check each file’s size

Plain `OPTIMIZE` looks for **active files smaller than the effective cutoff**. These files are candidates. Delta groups candidates that can be combined. If the table is partitioned by `order_date`, Monday’s files and Tuesday’s files are handled separately.

| Sizing in use | Cutoff for an individual file | Target for a compacted file |
|---|---|---|
| **Adaptive sizing**, on by default in Fabric Spark Runtime 2.0 and later | **Half the calculated target.** For a target of 128 MB, active files **under 64 MB** are size candidates. | With the default bounds, **128 MB** for tables under **10 GB**. Fabric raises the target as tables grow, up to **1 GB**. |
| **Adaptive sizing off**, with no table override and unchanged Spark defaults | **Under 1 GB**, from `spark.databricks.delta.optimize.minFileSize`. | **1 GB**, from `spark.databricks.delta.optimize.maxFileSize`. |

**Cutoff and target answer different questions.** The cutoff tells you which input files are small enough to consider. The target guides how much data to group. A partition with only 60 MB of eligible data can produce a file far below a 128 MB target. The final size also depends on how well the data compresses.

**Check the table before assuming a default.** `DESCRIBE DETAIL` shows `delta.targetFileSize.adaptive` if Fabric has stored a calculated target. A fixed `delta.targetFileSize` value such as `256m` takes precedence. Use the half-target rule above for adaptive sizing. The **128 MB** lower bound for the adaptive target is an output setting. In the example, the input cutoff is still **64 MB**.

### 2. Decide whether a group is worth rewriting

**Fast Optimize** adds a check when `OPTIMIZE` runs. For each group of small files, it checks the combined size and the number of files. When both are too low, it can skip the group and check again on a later run.

| Fast Optimize setting | Default or purpose |
|---|---|
| `spark.microsoft.delta.optimize.fast.enabled` | Turns this extra check on or off. |
| `spark.microsoft.delta.optimize.fast.minNumFiles` | **50 files**. When a group has too little data, having enough files can still qualify it for compaction. |
| `spark.microsoft.delta.optimize.fast.parquetCoefficient` | **1.3**. Multiply the effective input cutoff by this factor to estimate the group size needed before rewriting. With a **64 MB** cutoff, that is about **83 MB** of input files in the group. |

The lab has four tiny files. We switch Fast Optimize off for one run so you can see plain compaction combine them.

### 3. Choose when to do the work

| Feature | When it works | When to consider it |
|---|---|---|
| **Optimize Write** | Before files are written. It groups incoming rows to produce fewer output files. | A write would otherwise produce many small files. Grouping adds work to the write. The table switch is `delta.autoOptimize.optimizeWrite`. |
| **Auto compaction** | After a write commits, if enabled and enough small files qualify. | Small writes are frequent. Compaction can add time to some writes. The table switch is `delta.autoOptimize.autoCompact`. |
| **Manual or scheduled OPTIMIZE** | When a notebook or a maintenance job runs the command. | You want to compact existing files during a quieter period. In Fabric, you can schedule a pipeline with a **Lakehouse Maintenance** activity. |

Auto compaction has its **own** threshold and file-size settings. Its documented session defaults are **50** small files (`spark.databricks.delta.autoCompact.minNumFiles`) and a **128 MB** output target (`spark.databricks.delta.autoCompact.maxFileSize`). With those settings, the minimum size is normally half the target (**64 MB**) unless configured separately. A table target or adaptive sizing can change the effective sizes.

### 4. Read the result and decide what to do next

| What you observe | How to read it |
|---|---|
| The active file count is unchanged. | Check the run status and file metrics. A successful run that added and removed zero files had nothing to rewrite or skipped the group. Equal nonzero counts mean files were rewritten. For a failed run, open the job error. |
| You run plain `OPTIMIZE` twice. | With the same files and settings, the second run usually has nothing to rewrite. A new small batch gives Delta another chance to group files. A previously compacted file can stay as it is if it already meets the active size rules. |
| Files were rewritten. | Delta commits a new table version. The rows and schema stay the same. Old and new files may both occupy storage until cleanup. |
| A write to the same table overlaps compaction. | If both operations try to replace the same files, Delta can reject a conflicting commit. Check the error and rerun maintenance once the conflicting write has finished. |
| The file count fell. | You have proved the layout changed. To check performance, compare the same representative queries before and after, using query timings and scan metrics. |

**Where to look.** The `OPTIMIZE` output tells you how many files it added and removed. `DESCRIBE DETAIL` shows the current active file count. `DESCRIBE HISTORY` shows committed maintenance and its metrics. Use the notebook or **Monitor** for the status of a submitted run.

## Start here

1. **Workspace.** Open a workspace on an active Fabric Trial capacity where you can create items and run Spark. If you need a workspace, select **Workspaces → + New workspace → Advanced → Workspace type → Fabric Trial capacity → Apply**.
2. **Lakehouse.** Open a training Lakehouse, or select **+ New item → Lakehouse**, enter a name, and select **Create**.
3. **Notebook.** In the Lakehouse ribbon, select **Analyze data with → Notebook → New**. Use **PySpark (Python)** and confirm that the training Lakehouse is pinned as the default. If you change the default after Spark starts, restart the Spark session.
4. **Run the cells.** Put each code block in its own notebook cell. Run Cells 1–4 in order in the same Spark session. To restart, run Cell 1 again. It creates and prints the name of a fresh lab table.

---

## Task 1 — See how small writes become small files

### Cell 1 — Create four small batches and record the starting state

The first batch creates the table. The next three append to it. Each write uses one output partition, so the lab starts with four files. The cell pauses auto compaction during these writes, then restores the previous Spark setting. The first cell may take longer while Spark starts.

```python
from uuid import uuid4

table = f"s08_orders_{uuid4().hex[:8]}"
schema = "order_id INT, order_amount INT"
expected_rows = [(1001, 500), (1002, 750), (1003, 900), (1004, 800)]

def inspect_table(table_name):
    detail = spark.sql(f"DESCRIBE DETAIL {table_name}").first()
    orders = spark.table(table_name).orderBy("order_id")
    rows = [tuple(row) for row in orders.collect()]
    print(f"Active files: {detail['numFiles']} | Rows: {len(rows)}")
    print(f"Active file bytes: {detail['sizeInBytes']}")
    print("Orders:", rows)
    return detail, rows

auto_compact = "spark.databricks.delta.autoCompact.enabled"
previous_auto = spark.conf.get(auto_compact, None)
try:
    spark.conf.set(auto_compact, "false")
    for index, order in enumerate(expected_rows):
        mode = "errorifexists" if index == 0 else "append"
        batch = spark.createDataFrame([order], schema)
        batch.coalesce(1).write.format("delta").mode(mode).saveAsTable(table)
finally:
    if previous_auto is None:
        spark.conf.unset(auto_compact)
    else:
        spark.conf.set(auto_compact, previous_auto)

print("Lab table:", table)
before, before_rows = inspect_table(table)
assert before_rows == expected_rows
assert before["numFiles"] == 4, "Expected four active files before compaction."
before_version = spark.sql(
    f"DESCRIBE HISTORY {table} LIMIT 1"
).first()["version"]
print("Version before compaction:", before_version)
```

**Expected result.** Four active files, four rows, and version **3** after the initial write and three appends. The byte count can vary. The helper collects the rows because this lab has only four orders.

| Order ID | Amount |
|---:|---:|
| 1001 | 500 |
| 1002 | 750 |
| 1003 | 900 |
| 1004 | 800 |

---

## Task 2 — Compact the files and prove the rows stayed the same

### Cell 2 — Run OPTIMIZE and compare before and after

**Before the action.** The current table uses four files for four orders. Fast Optimize can skip very small groups of files. This cell turns it off for the lab command and then restores the previous Spark setting.

```python
fast_optimize = "spark.microsoft.delta.optimize.fast.enabled"
previous_fast = spark.conf.get(fast_optimize, None)
try:
    spark.conf.set(fast_optimize, "false")
    spark.sql(f"OPTIMIZE {table}").show(truncate=False)
finally:
    if previous_fast is None:
        spark.conf.unset(fast_optimize)
    else:
        spark.conf.set(fast_optimize, previous_fast)

after, after_rows = inspect_table(table)
assert after["numFiles"] < before["numFiles"], "Active file count did not fall."
assert after_rows == before_rows, "An order changed during compaction."
print("All order IDs and amounts match the starting table.")

spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").select(
    "version", "operation", "operationMetrics"
).show(truncate=False)
```

| Check | Before | Expected after |
|---|---:|---:|
| Active files | 4 | 1 |
| Orders | 4 | 4 |
| Order IDs and amounts | 1001/500, 1002/750, 1003/900, 1004/800 | Same four pairs |

**Expected result.** Both checks pass. In the new `OPTIMIZE` history entry (version **4** in this lab), look for `numRemovedFiles = 4` and `numAddedFiles = 1`.

Here, “removed” means the current version stopped using the original file references. The older files can still be in OneLake for time travel. A second compaction on the same layout can have nothing to rewrite. Run Cell 1 for a fresh starting state before repeating the demo. This lab measures the file layout. Measuring query speed takes a dataset and queries that represent your workload.

### Cell 3 — Inspect file-size and retention properties

```python
properties = spark.sql(f"DESCRIBE DETAIL {table}").first()["properties"]

for key in (
    "delta.targetFileSize",
    "delta.targetFileSize.adaptive",
    "delta.deletedFileRetentionDuration",
    "delta.logRetentionDuration",
):
    print(key, "=", properties.get(key, "not set on this table"))
```

**Expected result.** The cell prints four property names with their stored values or “not set on this table.” A missing property can still have a runtime default.

| Retention setting | Default | What it controls |
|---|---:|---|
| `delta.deletedFileRetentionDuration` | **7 days** | How long an obsolete data file must stay before `VACUUM` can delete it. |
| `delta.logRetentionDuration` | **30 days** | How long Delta retains old log entries. Delta cleans up eligible log files as checkpoints are written. |

---

## Task 3 — Read an older version and preview cleanup

```mermaid
flowchart LR
    A["OPTIMIZE retires old files"] --> B["Keep files during retention"]
    B --> C["Eligible after retention"]
    C --> D["VACUUM run removes files"]
```

**When can VACUUM delete an old file?** The current table must have stopped using it and the required time must have passed since it was removed from the current version. Reading it through time travel leaves that clock unchanged. A file can stay past retention until a cleanup job runs.

**Can an old version still appear in history after cleanup?** Yes. History lists commits. A version still needs its log information and all the data files required by the query. If the query needs a Parquet file that cleanup deleted, Spark can report a file-not-found error. Delta manages log cleanup separately.

**How do you set the window?** Set `delta.deletedFileRetentionDuration` on the table for its usual retention. For a single `VACUUM` run, `RETAIN` sets the duration in hours. Use the seven-day default in this lab.

### Cell 4 — Read the pre-compaction version and run a dry run

**Before the action.** The current table uses fewer files. The pre-compaction version still relies on the four original files, which were just retired.

```python
historical = spark.sql(
    f"SELECT order_id, order_amount FROM {table} "
    f"VERSION AS OF {before_version} ORDER BY order_id"
)
historical.show()
assert [tuple(row) for row in historical.collect()] == before_rows

candidates = spark.sql(f"VACUUM {table} DRY RUN")
candidate_count = candidates.count()
print("Files eligible for cleanup:", candidate_count)
assert candidate_count == 0, "A fresh lab table should have no eligible files."
```

**Expected result.** Time travel returns the same four orders. The dry run reports **0** files because the retired files are still inside the seven-day window. A dry run on a table with older eligible files would list their paths. `DRY RUN` previews the cleanup and leaves the files in place. A real cleanup can permanently delete files. Keep the Spark retention safety check (`spark.databricks.delta.retentionDurationCheck.enabled`) enabled for this lab.

### Find maintenance and retention in Fabric

1. **Open the dialog.** In **Lakehouse Explorer → Tables**, open the lab table’s **…** menu and select **Maintenance**. If your Lakehouse uses schemas, look in the default schema, typically **dbo**.
2. **Find the settings.** In **Run maintenance commands**, inspect the **Optimize** and **Vacuum** options. The Vacuum retention setting applies to the maintenance run. Use Cell 3 to inspect the properties stored on the table.
3. **Find job status.** **Run now** submits a Spark job. After a submission, check the **Notifications** bell or open **Monitor** and look for a `TableMaintenance` activity. In this lab, use the notebook dry run as your cleanup check.

---

## Active recall

1. Why does the current table use fewer files while the earlier version still works?
2. When would you choose Optimize Write, auto compaction, or a scheduled `OPTIMIZE`?
3. An obsolete file has been retired for eight days and retention is seven days. What must happen before the file is deleted? What happens to a version that needs it?

## References

- [Fabric trial](https://learn.microsoft.com/en-us/fabric/fundamentals/fabric-trial)
- [Fabric Lakehouse explorer](https://learn.microsoft.com/en-us/fabric/data-engineering/navigate-lakehouse-explorer)
- [Fabric Delta table maintenance](https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-table-maintenance)
- [Fabric table compaction](https://learn.microsoft.com/en-us/fabric/data-engineering/table-compaction)
- [Tune the size of Delta table data files](https://learn.microsoft.com/en-us/fabric/data-engineering/tune-file-size)
- [VACUUM Delta tables](https://learn.microsoft.com/en-us/fabric/data-engineering/delta-lake-vacuum)
- [Query Delta tables with time travel](https://learn.microsoft.com/en-us/fabric/data-engineering/delta-lake-time-travel)
- [Fabric Lakehouse Maintenance activity](https://learn.microsoft.com/en-us/fabric/data-factory/lakehouse-maintenance-activity)
- [Fabric Delta concurrency control](https://learn.microsoft.com/en-us/fabric/data-engineering/delta-lake-concurrency-control)
