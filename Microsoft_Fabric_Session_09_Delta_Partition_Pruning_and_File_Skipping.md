# Session 9 — How Delta Skips Files

The eComSphere analyst often filters orders by ID, date, or both. Which files can Delta skip for each query?

- **File skipping** uses details about each file, such as its smallest and largest order ID, to rule out individual files. It also works on an unpartitioned table.
- **Partition pruning** skips whole partitions when the query filters on a partition column.

| Time | What you’ll do |
|---|---|
| 0–15 min | Set up the notebook and create two tables with the same orders. |
| 15–28 min | Use min/max values to rule out files in the unpartitioned table. |
| 28–45 min | Query Monday’s orders, find the partition filter, and run the date-and-region examples. |
| 45–55 min | Combine a date filter and an order-ID filter and explain the remaining candidate. |
| 55–60 min | Discuss when partitioning helps and review the FAQ. |

[Setup](#setup) · [FAQ](#faq)

## Setup

1. **Workspace.** Open a workspace on an active Fabric Trial capacity where you can create tables and run Spark.
2. **Lakehouse.** Open a training Lakehouse. To create one, use **+ New item → Lakehouse**, enter a name, and select **Create**.
3. **Notebook.** From the Lakehouse ribbon, choose **Analyze data with → Notebook → New**. Use **PySpark (Python)**. Confirm the training Lakehouse is pinned as the default. If you change it after Spark has started, restart the Spark session.
4. **Run the cells.** Paste each Python block into its own notebook cell. Run Cells 0–8 in order. To replay the lab in the same session, start at Cell 1 for new lab tables.

### Cell 0 — Define the inspection helpers

Run once per Spark session. Later cells call these helpers to show table layout, build the same date query for either table, read the file statistics, and compare each query’s scan with the table state. The scan helper reads a metric from the Spark plan that just ran. If the runtime does not expose it to the notebook, the helper points you to Spark UI.

```python
from datetime import date
from uuid import uuid4

from py4j.protocol import Py4JError
from pyspark.sql import functions as F

def table_detail(table_name):
    return spark.sql(f"DESCRIBE DETAIL {table_name}").first()

def show_layout(table_name):
    detail = table_detail(table_name)
    print(f"{table_name} | partitions: {detail['partitionColumns']} "
          f"| active files: {detail['numFiles']}")
    print(f"  location: {detail['location']}")

def orders_for_date(table_name, day):
    return spark.sql(f"""
        SELECT order_id, order_date, order_amount
        FROM {table_name}
        WHERE order_date = DATE '{day.isoformat()}'
        ORDER BY order_id
    """)

def order_id_ranges(table_name):
    # This lab table is fresh and only has append commits.
    location = table_detail(table_name)["location"].rstrip("/")
    log_schema = (
        "add STRUCT<path: STRING, stats: STRING, "
        "partitionValues: MAP<STRING, STRING>>"
    )
    log = spark.read.schema(log_schema).json(f"{location}/_delta_log/*.json")
    stats_schema = "minValues STRUCT<order_id: INT>, maxValues STRUCT<order_id: INT>"
    return (
        log.where(F.col("add.path").isNotNull())
        .select(
            F.col("add.path").alias("file_path"),
            F.col("add.partitionValues")["order_date"].alias("partition_date"),
            F.from_json(F.col("add.stats"), stats_schema).alias("stats"),
        )
        .select(
            "file_path",
            "partition_date",
            F.col("stats.minValues.order_id").alias("min_order_id"),
            F.col("stats.maxValues.order_id").alias("max_order_id"),
        )
    )

def file_candidates(ranges, order_id, day=None):
    outside_range = (
        (F.col("min_order_id") > order_id) | (F.col("max_order_id") < order_id)
    )
    if day is None:
        decision = F.when(outside_range, "Skip by min/max")
    else:
        other_date = F.col("partition_date") != day.isoformat()
        decision = F.when(other_date, "Skip partition").when(
            outside_range, "Skip by min/max"
        )
    return ranges.withColumn("decision", decision.otherwise("May read"))

def table_state(table_name):
    detail = table_detail(table_name)
    history = spark.sql(f"DESCRIBE HISTORY {table_name} LIMIT 1").first()
    return history["version"], detail["numFiles"], detail["location"]

def scan_file_count(query):
    # Read metrics from this query's completed Spark scan.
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

def show_query_evidence(table_name, query):
    before = table_state(table_name)
    rows = query.collect()
    scanned = scan_file_count(query)
    after = table_state(table_name)

    print("Table:", table_name)
    print("Location:", before[2])
    print(f"Before: version {before[0]}, {before[1]} active files")
    print("Rows:", [tuple(row) for row in sorted(rows, key=lambda row: row.order_id)])
    if scanned is None:
        print("Files read: metric unavailable. Check this query in Spark UI.")
    else:
        print(f"Files read: {scanned} out of {before[1]} active files")
    print(f"After:  version {after[0]}, {after[1]} active files")
    print("Version, active file count, and location unchanged:", before == after)
```

**Expected result.** The cell defines the helpers and produces no output. The query helper collects only the few rows in this lab. **Active files** are files in the current Delta version. The count excludes transaction log files and data files retired by older writes. The log helper is for these fresh, append-only lab tables. A production table can also record file removals and checkpoints, so reading its JSON additions alone would not give you its current file list.

### Cell 1 — Create the same orders in two layouts

The first table has no partition column. Each of its three writes contains one date and creates one small file, which gives us three clear order-ID ranges to inspect. The second table has the same nine rows and is partitioned by `order_date`. It uses two writes so there are two files per date. Each write contains data for all three dates.

```python
suffix = uuid4().hex[:8]
plain_table = f"s09_orders_plain_{suffix}"
date_table = f"s09_orders_by_date_{suffix}"
schema = "order_id INT, order_date DATE, order_amount INT"

monday = date(2026, 11, 30)
tuesday = date(2026, 12, 1)
wednesday = date(2026, 12, 2)

batches = [
    [(1001, monday, 500), (1002, monday, 750), (1003, monday, 900)],
    [(1101, tuesday, 450), (1102, tuesday, 800), (1103, tuesday, 650)],
    [(1201, wednesday, 600), (1202, wednesday, 850), (1203, wednesday, 950)],
]

for index, batch in enumerate(batches):
    mode = "errorifexists" if index == 0 else "append"
    (spark.createDataFrame(batch, schema).coalesce(1)
     .write.format("delta").mode(mode).saveAsTable(plain_table))

for index, rows in enumerate((
    [batch[0] for batch in batches],
    [row for batch in batches for row in batch[1:]],
)):
    mode = "errorifexists" if index == 0 else "append"
    (spark.createDataFrame(rows, schema).coalesce(1)
     .write.format("delta").mode(mode)
     .partitionBy("order_date").saveAsTable(date_table))

show_layout(plain_table)
show_layout(date_table)
```

**Expected result.** The first table shows `partitions: []` and three active files. The second shows `partitions: ['order_date']` and normally six active files, two for each date. Both contain nine rows. In **Lakehouse Explorer → Tables**, refresh the list and open either lab table to preview its rows. For a Lakehouse with schemas, look under the default schema, usually **dbo**.

---

## Task 1 — Use min/max to rule out individual files

Start with **order 1202** on the unpartitioned table. Delta recorded the smallest and largest order ID in each file when it wrote that file. If the requested ID is outside a file’s range, that file cannot contain the order.

### Cell 2 — Read the real file ranges and predict the candidates

```python
wanted_order = 1202
ranges = order_id_ranges(plain_table)

file_candidates(ranges, wanted_order).select(
    "min_order_id", "max_order_id", "decision"
).orderBy("min_order_id").show(truncate=False)
```

**Expected result.** The three ranges come from the Delta log of the table you created.

| File min | File max | Can the file contain 1202? |
|---:|---:|---|
| 1001 | 1003 | Skip by min/max |
| 1101 | 1103 | Skip by min/max |
| 1201 | 1203 | May read |

The helper applies the min/max rule to actual file metadata. Its output shows **which files the statistics can rule out**. The Spark UI shows the measured scan count when that metric is available. A file marked **May read** can still contain zero matching rows.

### Cell 3 — Look up order 1202

```python
order_lookup = spark.table(plain_table).where(F.col("order_id") == wanted_order)
show_query_evidence(plain_table, order_lookup)
```

**Expected result.** One row. Order **1202** was placed on **2026-12-02** for **850**. The query reads **1 of 3 active files** when the runtime exposes the scan metric. The before and after states both show **version 2, three active files, and the same location**. The min/max table explains why the other two files can be skipped.

**Optional · Check the actual scan.** From the Fabric notebook’s monitoring menu, open **Spark UI**. In **SQL / DataFrame**, open the execution for Cell 3 and check the file scan for **number of files read**, if shown. Compare that number with the three active files from Cell 1. The range table predicts one candidate file.

---

## Task 2 — Skip whole date partitions

Before you run the query, predict which partition matches `order_date = 2026-11-30`.

```mermaid
flowchart LR
    Q["Filter on Monday"] --> M["Monday partition: keep"]
    Q --> T["Tuesday partition: skip"]
    Q --> W["Wednesday partition: skip"]
```

### Cell 4 — Compare the Monday rows

```python
plain_monday = orders_for_date(plain_table, monday)
partitioned_monday = orders_for_date(date_table, monday)

show_query_evidence(plain_table, plain_monday)
show_query_evidence(date_table, partitioned_monday)
```

**Expected result.** Both return the following three rows. The unpartitioned table can read **1 of 3** files using date statistics. The date-partitioned table reads **2 of 6** files from the Monday partition. The unpartitioned table stays at **version 2** with three active files. The date-partitioned table stays at **version 1** with six active files. Both keep their original locations.

| order_id | order_date | order_amount |
|---:|---|---:|
| 1001 | 2026-11-30 | 500 |
| 1002 | 2026-11-30 | 750 |
| 1003 | 2026-11-30 | 900 |

### Cell 5 — Find the date filter in the scan plan

```python
print("Unpartitioned scan")
plain_monday.explain("formatted")

print("Partitioned scan")
partitioned_monday.explain("formatted")
```

**Expected result.** In the scan for the partitioned table, find `PartitionFilters` and the condition `order_date = 2026-11-30`. The unpartitioned scan has no date partition filter. Formatting can differ by Spark runtime.

The result rows show **what matched**. The partition filter in the scan plan shows **how Spark can narrow the read**. The unpartitioned table can still benefit from file statistics. To measure the number of files read, check the runtime scan metrics.

### Cell 6 — Create a table partitioned by date and region

A table with one partition column has one folder per distinct value. With two partition columns, each date and region combination present in the data gets its own subfolder, such as `order_date=2026-11-30/region=West/`.

```python
region_table = f"s09_orders_by_date_region_{suffix}"
regional_orders = [
    (1001, monday, 500, "East"),
    (1002, monday, 750, "West"),
    (1101, tuesday, 450, "East"),
    (1102, tuesday, 800, "West"),
]

(spark.createDataFrame(regional_orders, schema + ", region STRING").coalesce(1)
 .write.format("delta").partitionBy("order_date", "region").saveAsTable(region_table))

show_layout(region_table)
```

**Expected result.** Four active files at the printed table location, one per date and region combination. The layout shows `['order_date', 'region']`.

### Cell 7 — Compare three filters on the two-column table

```python
regional = spark.table(region_table)
on_monday = F.col("order_date") == F.lit(monday)
in_west = F.col("region") == "West"

print("Date only")
show_query_evidence(region_table, regional.where(on_monday))

print("Region only")
show_query_evidence(region_table, regional.where(in_west))

print("Date and region")
show_query_evidence(region_table, regional.where(on_monday & in_west))
```

| Filter | Partitions that match | Order IDs | Expected files read |
|---|---|---|---:|
| Monday | Monday/East and Monday/West | 1001, 1002 | 2 of 4 |
| West | Monday/West and Tuesday/West | 1002, 1102 | 2 of 4 |
| Monday and West | Monday/West | 1002 | 1 of 4 |

**Before and after.** All three queries leave **version 0, four active files, and the same location**. Spark can prune by `region` alone even though it is the second partition column.

---

## Task 3 — Use both techniques on one query

Ask for **order 1003 on Monday, 2026-11-30**, on the partitioned table. The date lets Delta rule out Tuesday and Wednesday. Monday still has two files. Their ID ranges give Delta another way to narrow the read.

### Cell 8 — Inspect the candidates and run the combined query

```python
wanted_day = monday
wanted_order = 1003

file_candidates(order_id_ranges(date_table), wanted_order, wanted_day).select(
    "partition_date", "min_order_id", "max_order_id", "decision"
).orderBy("partition_date", "min_order_id").show(truncate=False)

combined_query = spark.table(date_table).where(
    (F.col("order_date") == F.lit(wanted_day))
    & (F.col("order_id") == wanted_order)
)
show_query_evidence(date_table, combined_query)
```

| Which files? | How many? | What the metadata tells you |
|---|---:|---|
| Tuesday and Wednesday | 4 | The dates do not match. Partition pruning can rule out those files. |
| Monday, ID range 1001–1001 | 1 | Order 1003 is outside the file’s range. File skipping can rule it out. |
| Monday, ID range 1002–1003 | 1 | The requested ID is in range. This file may contain the order. |

**Expected result.** The helper labels four files **Skip partition**, one file **Skip by min/max**, and one file **May read**. The Spark query returns **1003 · 2026-11-30 · 900** and should read **1 of 6 active files**. The before and after states both show **version 1, six active files, and the same location**. The helper’s candidate labels come from the Delta log. The scan count comes from the query that actually ran.

## When should you partition a table?

Start with the filters and writes your table actually gets. Date partitions can help when queries use a date filter and each partition has enough data. Splitting a small table into many tiny partitions can create more small files. A nearly unique column such as `order_id` would create too many partitions for this example. The three-date setup makes pruning easy to see and does not demonstrate a production performance gain.

## FAQ

**Does an unpartitioned table support file skipping?**  
Yes. Delta can use file statistics on supported columns even when the table has no partitions.

**Do all columns have min/max statistics?**  
Fabric collects statistics for the first **32 columns** by default, subject to type support. The property `delta.dataSkippingNumIndexedCols` controls the count. `order_id` is the first column in this lab.

**What if a file has a range of 1001–1203 and I request 1202?**  
The range overlaps the filter, so min/max alone cannot rule the file out. A closer grouping of similar IDs can give files narrower ranges.

**Why might the notebook say “metric unavailable”?**  
Some Spark runtimes expose different scan metrics. Open the query in **Spark UI → SQL / DataFrame** and look for the file scan’s **number of files read**. If the runtime does not expose a file count there either, report the candidate count from the Delta log as an estimate.

**Do I have to filter on the first partition column?**  
No. On a table partitioned by date and region, a region-only filter can skip the other regions across all dates.

**Can both kinds of skipping help the same query?**  
Yes. A date filter can narrow the partitions and an order ID filter can help rule out individual files within the remaining data.

## Quick check

1. What is the difference between skipping a partition and skipping a file?
2. Which file can be skipped when you ask for 1202, one with range 1101–1103 or one with range 1201–1203?
3. In the combined query, which filter rules out four files, and which one rules out a fifth?

## References

- [Lakehouse Explorer and notebook navigation](https://learn.microsoft.com/en-us/fabric/data-engineering/navigate-lakehouse-explorer)
- [Partitioning for Delta tables](https://learn.microsoft.com/en-us/fabric/data-engineering/delta-lake-partitioning)
- [File skipping for Delta tables](https://learn.microsoft.com/en-us/fabric/data-engineering/delta-lake-file-skipping)
- [Spark monitoring in Fabric notebooks](https://learn.microsoft.com/en-us/fabric/data-engineering/spark-monitor-debug)
- [Spark Web UI and SQL metrics](https://spark.apache.org/docs/latest/web-ui.html)
