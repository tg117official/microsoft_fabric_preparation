# Session 10 — Z-Order and V-Order in Microsoft Fabric

The eComSphere analyst wants order **1202**. Every starting file covers a wide range of order IDs. Can we arrange the same orders so Spark opens fewer files?

| Operation | What it does | What you’ll check |
|---|---|---|
| Plain `OPTIMIZE` | Combines eligible small Parquet files. | How many active files remain. |
| `OPTIMIZE … ZORDER BY` | Groups nearby values so each file can cover a narrower range. | Which files may contain order 1202 and how many Spark reads. |
| `OPTIMIZE … VORDER` | Changes how values are arranged, encoded, and compressed inside the Parquet files it rewrites. | The rewrite metrics, the total size of current data files, and the lookup result. |

| Minutes | What you’ll do |
|---|---|
| 0–8 | Predict which files might contain order 1202. |
| 8–20 | Create three copies and record the starting layout. |
| 20–40 | Compare Z-Order and plain compaction. |
| 40–52 | Run V-Order and inspect the rewrite. |
| 52–60 | Review the evidence, choose when to automate each operation, and discuss the FAQ. |

[Setup](#setup) · [FAQ](#faq)

## Setup

1. **Workspace.** Use a workspace on an active Fabric Trial capacity where you can create tables and run Spark.
2. **Lakehouse.** Open a training Lakehouse. To create one, select **+ New item → Lakehouse**, enter a name, and select **Create**.
3. **Notebook.** In the Lakehouse ribbon, select **Analyze data with → Notebook → New**. Use **PySpark (Python)** and check that your training Lakehouse is pinned as the default. Restart Spark if you change the default after Spark starts.
4. **Run.** Paste each block into its own cell. Run Cells 0–5 in order. To repeat in the same Spark session, begin at Cell 1 for fresh table names.

### Cell 0 — Define the inspection and rewrite helpers

Run this once. The helpers show the table version, file ranges, lookup result, and scan count. Each exercise shows the complete SQL in its own cell. If the runtime doesn’t expose the scan count to Python, use the Spark UI path below.

```python
import json
from itertools import groupby
from uuid import uuid4

from py4j.protocol import Py4JError
from pyspark.sql import functions as F


def table_state(table):
    detail = spark.sql(f"DESCRIBE DETAIL {table}").first()
    version = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"]
    return detail, version


def current_files(detail, version):
    # This lab uses fresh tables with a few JSON commits.
    location = detail["location"].rstrip("/")
    paths = [f"{location}/_delta_log/{v:020d}.json" for v in range(version + 1)]
    records = spark.read.text(paths).select(
        F.input_file_name().alias("commit"), "value"
    ).orderBy("commit").collect()

    active = {}
    for _, entries in groupby(records, key=lambda row: row.commit):
        actions = [json.loads(row.value) for row in entries]
        for action in actions:
            if "remove" in action:
                active.pop(action["remove"]["path"], None)
        for action in actions:
            if "add" in action:
                added = action["add"]
                active[added["path"]] = added
    return active.values()


def files_read(query):
    try:
        nodes = [query._jdf.queryExecution().executedPlan()]
        counts = []
        while nodes:
            node = nodes.pop()
            kind = node.getClass().getSimpleName()
            if kind == "AdaptiveSparkPlanExec":
                nodes.append(node.executedPlan())
                continue
            if kind.endswith("QueryStageExec"):
                nodes.append(node.plan())
                continue
            if "Scan" in kind and node.metrics().contains("numFiles"):
                counts.append(node.metrics().apply("numFiles").value())
            children = node.children().iterator()
            while children.hasNext():
                nodes.append(children.next())
        return counts[0] if len(counts) == 1 else None
    except (AttributeError, NotImplementedError, Py4JError):
        return None


def show_evidence(table, order_id=1202):
    detail, version = table_state(table)
    total = detail["numFiles"]
    print(f"{table} | Version {version} | {total} active files")
    print("Location:", detail["location"])
    print(f"Total size of current data files: {detail['sizeInBytes'] / 1024:.1f} KiB")

    files = list(current_files(detail, version))
    ranges = []
    for file in files:
        stats = json.loads(file.get("stats") or "{}")
        low = (stats.get("minValues") or {}).get("order_id")
        high = (stats.get("maxValues") or {}).get("order_id")
        ranges.append((low, high))

    candidates = 0
    for low, high in sorted(ranges, key=lambda pair: (pair[0] is None, pair[0])):
        may_read = low is None or high is None or low <= order_id <= high
        candidates += int(may_read)
        print(f"Order ID range {low}–{high} | {'May read' if may_read else 'Can skip'}")

    query = spark.table(table).where(F.col("order_id") == order_id).select(
        "order_id", "order_amount"
    )
    rows = query.collect()
    measured = files_read(query)
    print("Lookup result:", [tuple(row) for row in rows])
    if len(files) == total:
        print(f"Candidate files from Delta statistics: {candidates} of {total}")
    else:
        print("Candidate count unavailable. The log and table file counts differ.")
    if measured is None or measured > total or (measured == 0 and rows):
        print("Files read: check the lookup scan in Spark UI.")
    else:
        print(f"Files read by Spark: {measured} of {total}")


def set_lab_options():
    settings = {
        "spark.databricks.delta.autoCompact.enabled": "false",
        "spark.databricks.delta.optimizeWrite.enabled": "false",
        "spark.microsoft.delta.optimize.fast.enabled": "false",
        "spark.microsoft.delta.targetFileSize.adaptive.enabled": "false",
        "spark.sql.parquet.vorder.default": "false",
    }
    for key, value in settings.items():
        spark.conf.set(key, value)


def set_lab_file_target(table):
    detail, version = table_state(table)
    largest = max(file["size"] for file in current_files(detail, version))
    target = str(2 * largest + 1024)
    spark.conf.set("spark.databricks.delta.optimize.minFileSize", target)
    spark.conf.set("spark.databricks.delta.optimize.maxFileSize", target)


def run_optimize(table, statement):
    result = spark.sql(statement).collect()
    for row in result:
        fields = row.asDict(recursive=True)
        metrics = fields.get("metrics") or fields
        if "numFilesAdded" in metrics and "numFilesRemoved" in metrics:
            print(f"Files added: {metrics['numFilesAdded']} | "
                  f"Files retired: {metrics['numFilesRemoved']}")
        else:
            print("OPTIMIZE result:", fields)
    show_evidence(table)
```

**Expected result.** Cell 0 defines the helpers. The settings in Cell 1 apply to this notebook’s Spark session. The small output target helps the lab retain several files after a rewrite.

**What counts as a current file?** If the latest Delta version uses two Parquet files of 10 MB and 15 MB, it has **two active files totaling 25 MB**. Older Parquet files can still exist for time travel. The displayed total covers the current table’s data files. It tells you the size in storage, while the scan count tells you how many files a particular lookup opened. `KiB` means units of 1,024 bytes, which makes the tiny lab files easier to compare.

---

## Task 1 — Record the starting layout

### Cell 1 — Create three matching copies

Each copy starts with **8,192 orders**. The code spreads nearby IDs across different files. The text column gives the rewrite enough data to work with.

```python
set_lab_options()

suffix = uuid4().hex[:8]
plain = f"s10_plain_{suffix}"
zordered = f"s10_zorder_{suffix}"
vordered = f"s10_vorder_{suffix}"

orders = spark.range(0, 8192, numPartitions=8).selectExpr(
    "CAST(1000 + (id % 1024) * 8 + (id DIV 1024) AS INT) AS order_id",
    "CAST(100 + id % 900 AS INT) AS order_amount",
    """concat(
        sha2(CAST(id AS STRING), 256),
        sha2(concat('order-', CAST(id AS STRING)), 256)
    ) AS order_note"""
)

for table in (plain, zordered, vordered):
    orders.write.format("delta").mode("errorifexists").saveAsTable(table)

set_lab_file_target(plain)
print("Lab tables:", plain, zordered, vordered)
```

**Expected result.** Three new Delta tables. Refresh **Lakehouse Explorer → Tables** to see them. In a Lakehouse with schemas, expand the default schema, usually **dbo**.

### Cell 2 — Inspect the three starting layouts

```python
for table in (plain, zordered, vordered):
    show_evidence(table)
```

**Expected result.** Each starts at **version 0**. Expect **eight active files** per table, all with ranges that include `1202`. Only one file contains the actual order. Each lookup returns **order 1202, amount 373**.

---

## Task 2 — Compare Z-Order and plain compaction

### Cell 3 — Group nearby IDs with Z-Order

The starting files have wide, overlapping ID ranges. Both rewrites preserve the data. The diagrams show what the file ranges can do for order `1202`.

```mermaid
flowchart LR
    A["Eight files with overlapping ID ranges"] -->|Plain OPTIMIZE| B["Fewer files with wide ranges"]
    A -->|Z-Order by order ID| C["Files with narrower ranges"]
    B --> D["Lookup may still scan every file"]
    C --> E["Lookup can skip more files"]
```

```python
zorder_sql = f"OPTIMIZE {zordered} ZORDER BY (order_id)"
run_optimize(zordered, zorder_sql)
```

**Expected result.** The rewrite produces a new version and the same row **1202 · 373**. Look for narrower ranges, fewer candidate files, and fewer files read. Record the actual counts from your run.

### Choose Z-Order keys and decide when to run it

- **Start with one key.** Pick a column used by frequent filters that match a small share of the table. Microsoft recommends **1–4 columns** for best results. That’s guidance on key choice. Each additional key can make grouping less effective for any one column.
- **Check file statistics.** Use columns that have min/max statistics so Delta can skip files after the rewrite. For a partitioned table, choose data columns within the partitions. For example, partition by `order_date` and Z-Order by `order_id`. Z-Order works separately inside each partition.
- **Run it when new or changed data makes the lookup read more files.** One manual run is enough for the demo. To automate it, put the full `OPTIMIZE … ZORDER BY (...)` statement in a scheduled Fabric notebook or in a Data Factory **Notebook** activity after ingestion. In a pipeline, connect it to the ingestion step’s success path. For time-based runs, use **Home → Schedule**. Include the keys on every run. Fabric’s auto compaction handles small files. It does not remember Z-Order keys for future writes.
- **For new designs on Runtime 2.0 or later,** Microsoft recommends liquid clustering for most workloads. A liquid-clustered table and a Z-Order workflow are separate layout choices.

### Cell 4 — Compact the matching copy without choosing a column

The plain copy still starts at version 0 with eight overlapping file ranges.

```python
compact_sql = f"OPTIMIZE {plain}"
run_optimize(plain, compact_sql)
```

**Expected result.** Plain compaction can reduce the active file count while leaving wide, overlapping order ID ranges. The lookup still returns **1202 · 373**.

| What you compare | What it tells you |
|---|---|
| Total active files before and after | Whether compaction left fewer files for the table to use. |
| Candidate files out of total active files | Whether the order ID ranges let Delta rule out files. |
| Spark files read out of total active files | How many files this particular lookup actually scanned. |

**Example comparison.** One local Delta run read **8 of 8** files before either rewrite, **4 of 4** after plain compaction, and **1 of 3** after Z-Order. Record the counts from your Fabric run. **Files retired** means the current table stopped using the files. They can still be stored for time travel.

If the helper cannot read the scan metric, open **Spark UI → SQL / DataFrame** from the notebook’s monitoring menu. Open the order lookup and check the file scan’s **number of files read**, if available. If the metric is unavailable, record the candidate count under its own label.

### Decide how to keep small files under control

| Option | When it runs | Setting or action |
|---|---|---|
| **Optimize Write** | During a write. Spark groups that write’s output into fewer files. | Set the table property `delta.autoOptimize.optimizeWrite = true` or enable `spark.databricks.delta.optimizeWrite.enabled` for the session. |
| **Auto compaction** | After a write commits, if enough small files qualify. It runs in the writer’s job and can add time to the write. | Set `delta.autoOptimize.autoCompact = true` on the table or enable `spark.databricks.delta.autoCompact.enabled` for the session. Fabric documents a default trigger of **50** qualifying small files per partition, controlled by `spark.databricks.delta.autoCompact.minNumFiles`. |
| **On-demand or scheduled compaction** | When you invoke plain `OPTIMIZE`. | Run it manually or schedule a notebook or a Data Factory **Lakehouse Maintenance** activity. For a schema-enabled Lakehouse, use a notebook. Microsoft lists a schema-enabled Lakehouse limitation for the activity. |

If writes already produce well-sized files and the table stays healthy, a recurring compaction job may add little benefit. Use the active-file count, file sizes, and query evidence to decide. **Fast Optimize** only checks whether to skip work during an optimization run. It has no schedule of its own.

---

## Task 3 — See what V-Order changes inside Parquet files

Imagine `Delivered` appears thousands of times in an orders column. Parquet can store the word once in a dictionary and use short codes for repeated values. **V-Order changes how Fabric arranges, encodes, and compresses data inside the Parquet files it writes.** Fabric can also change the way a file groups rows into chunks for reading. A dictionary is an example of encoding within one file. A database index is a separate structure used to locate matching rows.

**V-Order takes no column list.** The writer applies the layout to each file it writes with V-Order enabled. For the demo, `OPTIMIZE … VORDER` applies it to the files that the command rewrites.

Z-Order helps Spark decide **which files to open**. V-Order helps Spark **read the files it opens**. The lookup can open the same number of files after V-Order.

### Cell 5 — Rewrite the third copy and compare it with plain compaction

The V-Order copy still has the starting layout. The explicit `VORDER` option applies to the files rewritten in this run.

```python
vorder_sql = f"OPTIMIZE {vordered} VORDER"
run_optimize(vordered, vorder_sql)
```

**Expected result.** Look for files added and retired, a new Delta version, and the same lookup result **1202 · 373**. If the output reports zero files rewritten, there is no new layout to compare. Check that the table is the fresh V-Order copy from Cell 1 and that the lab settings were applied. Compare the **total size of current data files** before and after. Also compare against the plain compaction copy, because compaction itself can change the size. V-Order may help reads even when the same number of files is opened. Use representative data and queries to measure a speed difference.

### Choose when to apply V-Order

| Scope | Setting or command | When to use it |
|---|---|---|
| **One write** | DataFrame writer option `parquet.vorder.enabled = true`. | Enable it for a specific write to a read-heavy table. |
| **One Delta table** | Table property `delta.parquet.vorder.enabled = true`. | Set the default for future writes to a selected table. Plain `OPTIMIZE` can also use this table setting for the files it rewrites. |
| **Spark session** | `spark.sql.parquet.vorder.default = true`. | Enable it for Parquet writes in that session. New Fabric workspaces default to `false`. Prefer a narrower setting when only one table needs it. |
| **Existing files** | Run `OPTIMIZE table_name VORDER` in a Fabric Spark notebook. | Rewrite eligible files with V-Order. For recurring maintenance, schedule that notebook or run it through a pipeline **Notebook** activity after a load. |

**How often?** Decide based on the table’s workload.

```mermaid
flowchart LR
    A{"Read-heavy table"} -->|No| B["Keep V-Order off unless measurements justify it"]
    A -->|Yes| C{"New files already use V-Order"}
    C -->|Yes| D["Use the write setting"]
    C -->|No| E["Consider a rewrite after a substantial load"]
```

For a read-heavy Gold table, measure a representative reporting query and the extra write cost. A write setting applies to future files. Existing files get the new layout when a rewrite reaches them.

## FAQ

**Which columns are good Z-Order candidates?**  
Start with one commonly filtered column with file statistics. Our lookup uses `order_id`. Add keys only when your queries benefit from them.

**Does V-Order change the order IDs, amounts, or row count?**  
It rewrites the files with the same data values. In this demo, the lookup returns the same ID and amount.

**Is V-Order on by default?**  
Fabric Spark disables it in newly created workspaces so writes can be faster. A notebook or table can have its own setting. The explicit `VORDER` clause applies it to the files that the command rewrites.

**Can Fabric use both in one command?**  
Yes. For example, `OPTIMIZE orders ZORDER BY (order_id) VORDER`.

## Quick check

1. Why could all eight starting files be candidates even though only one contains order 1202?
2. What evidence would show that Z-Order helped if plain compaction and Z-Order leave the same number of active files?
3. A query still opens two files after V-Order. What might have changed inside those files?

## References

- [Microsoft Learn — Lakehouse Explorer](https://learn.microsoft.com/en-us/fabric/data-engineering/navigate-lakehouse-explorer)
- [Microsoft Learn — Table compaction](https://learn.microsoft.com/en-us/fabric/data-engineering/table-compaction)
- [Microsoft Learn — Z-Order](https://learn.microsoft.com/en-us/fabric/data-engineering/delta-lake-z-order)
- [Microsoft Learn — V-Order](https://learn.microsoft.com/en-us/fabric/data-engineering/delta-optimization-and-v-order)
- [Microsoft Learn — Lakehouse Maintenance activity](https://learn.microsoft.com/en-us/fabric/data-factory/lakehouse-maintenance-activity)
- [Microsoft Learn — Run and schedule a Fabric Notebook activity](https://learn.microsoft.com/en-us/fabric/data-factory/notebook-activity)
- [Microsoft Learn — Spark monitoring in Fabric notebooks](https://learn.microsoft.com/en-us/fabric/data-engineering/spark-monitor-debug)
