# Session 12 — Liquid Clustering in Microsoft Fabric

**60 minutes · Fabric Lakehouse · Spark Runtime 2.0**

The eComSphere support team looks up orders by customer. A month later, the main workload shifts to filtering by order date. You’ll use the same orders table to see how easily you can change its layout, what work that change triggers, and when a different layout would make more sense.

| Time | What you’ll do |
|---|---|
| 0–12 min | Choose between partitioning, Z-Order, and liquid clustering |
| 12–28 min | Create a clustered orders table and capture the starting layout |
| 28–42 min | Run `OPTIMIZE` and compare the same customer lookup |
| 42–55 min | Switch to `order_date` and verify what changes before and after `OPTIMIZE FULL` |
| 55–60 min | Pick a maintenance schedule and explain the result |

[Choose a layout](#choose-a-layout) · [Setup](#setup) · [Change the key](#change-the-key) · [FAQ](#faq)

## Choose a layout

| Option | What it changes | When eComSphere should use it |
|---|---|---|
| **Partitioning** | Creates directories for values such as `region`. Queries that filter on the partition column can skip whole partitions. | Separate pipelines concurrently merge North and South region orders. Each merge explicitly targets its own region in the **target** condition, and each partition has enough data to justify its own files. Microsoft suggests aiming for at least 1 GB per partition. |
| **Z-Order** | Groups similar values into files. You supply the columns each time you run `OPTIMIZE … ZORDER BY`. | A mature orders table already has a measured Z-Order job on stable filters, or you need to maintain an older runtime. It can also improve file skipping **within** existing partitions, for example by Z-Ordering on `customer_id` inside region partitions. |
| **Liquid clustering** | Stores the clustering keys in table metadata. `OPTIMIZE` uses them to group rows across files and improve file skipping. | A growing Runtime 2.0 orders table gets selective reads by customer or date, those patterns may evolve, and you have no need for physical partitions to isolate writers. |
| **V-Order** | Changes the layout, encoding, and compression **inside** Parquet files. | Evaluate it separately for a read-heavy consumer such as Power BI Direct Lake. It can complement liquid clustering. |

**On the same table.** Liquid clustering is incompatible with **partitioning** and **Z-Order**. Z-Order can work on a partitioned table. V-Order is independent of that choice. For a small table that already meets its read and write targets, a plain Delta layout is a reasonable starting point.

**Decide.** One nightly writer, many customer lookups, and millions of distinct customers. Which layout would you try first? How would the decision change if several writers had to merge into separate regions concurrently?

### What file skipping looks like

For `WHERE customer_id = 1202`, Delta can rule out any file whose customer range excludes 1202. Here is an illustrative layout.

| Layout | File A range | File B range | Files that could match |
|---|---:|---:|---|
| Mixed values | 0–7999 | 10–8191 | **A and B** |
| Clustered by customer | 0–4095 | 4096–8191 | **A only** |

---

## Setup

1. Open an active **Fabric Trial** workspace and a training Lakehouse. To create a Lakehouse, select **+ New item → Lakehouse**.
2. From the Lakehouse ribbon, choose **Analyze data with → Notebook → New**. Confirm the Lakehouse is pinned as the default and use **PySpark (Python)**.
3. Use **Fabric Spark Runtime 2.0**. Check the notebook’s selected environment. If it uses workspace defaults, check **Workspace settings → Data Engineering/Science → Spark settings → Environment**. Restart Spark after changing the runtime or default Lakehouse.
4. Run one code block per cell, in order. Cell 1 creates an isolated table with a fresh suffix. Start again at Cell 1 for a clean run.

### Cell 1 — Create and load the orders table

Start with `customer_id` because support queries filter by customer. A **clustering key** is a column whose values Delta uses to decide which rows to group into the same files.

```python
from uuid import uuid4

table = f"s12_orders_{uuid4().hex[:8]}"

spark.sql(f"""
    CREATE TABLE {table} (
        order_id BIGINT, customer_id BIGINT, order_date DATE, note STRING
    )
    USING DELTA
    CLUSTER BY (customer_id)
    TBLPROPERTIES (
        'delta.targetFileSize' = '512k',
        'delta.autoOptimize.optimizeWrite' = 'false',
        'delta.autoOptimize.autoCompact' = 'false'
    )
""")

spark.sql(f"""
    INSERT INTO {table}
    SELECT /*+ REPARTITION(8) */
        id AS order_id,
        pmod(id, 8192) AS customer_id,
        date_add(DATE '2026-11-01', CAST(id DIV 8192 AS INT)) AS order_date,
        sha2(CAST(id AS STRING), 512) AS note
    FROM range(65536)
""").collect()

spark.sql(f"""
    SELECT count(*) AS orders, count(DISTINCT customer_id) AS customers,
           min(order_date) AS first_day, max(order_date) AS last_day
    FROM {table}
""").show()
```

**Expected.** 65,536 orders · 8,192 customers · 1–8 November 2026. The small target size and mixed input files make file skipping visible in a small lab. These settings apply only to this lab table.

### Cell 2 — Inspect the starting layout

Delta records file additions and removals in `_delta_log`. This helper reads the short log of your fresh lab table and reports which **active** files *could* match each filter based on their minimum and maximum values. A file with missing statistics stays a candidate.

```python
import json

def inspect_layout():
    detail = spark.sql(f"DESCRIBE DETAIL {table}").first().asDict()
    version = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"]
    log_dir = detail["location"].rstrip("/") + "/_delta_log"
    paths = [f"{log_dir}/{v:020d}.json" for v in range(version + 1)]

    commits = (
        spark.read.option("wholetext", True).text(paths)
        .selectExpr("_metadata.file_name AS file", "value")
        .orderBy("file").collect()
    )
    active = {}
    for commit in commits:
        actions = [json.loads(line) for line in commit.value.splitlines() if line]
        for action in actions:
            if "remove" in action:
                active.pop(action["remove"]["path"], None)
        for action in actions:
            if "add" in action:
                added = action["add"]
                active[added["path"]] = json.loads(added.get("stats") or "{}")

    print(f"Version {version} | keys: {detail.get('clusteringColumns')} "
          f"| active files: {detail['numFiles']}")
    if len(active) != detail["numFiles"]:
        print("File inventory differs from table metadata. Skip the range counts.")
        return None

    for column, value in [("customer_id", 1202), ("order_date", "2026-11-03")]:
        candidates = 0
        for stats in active.values():
            lo = stats.get("minValues", {}).get(column)
            hi = stats.get("maxValues", {}).get(column)
            candidates += int(lo is None or hi is None or lo <= value <= hi)
        print(f"{column} = {value}: {candidates}/{len(active)} candidate files")
    return set(active)

before_optimize = inspect_layout()

lookup_sql = f"""
    SELECT count(*) AS orders_for_customer_1202
    FROM {table} WHERE customer_id = 1202
"""
spark.sql(lookup_sql).show()
```

**Expected.** Key `customer_id` and **8 orders** for customer 1202. Record the number of candidate files for both filters. These are estimates from file statistics. A candidate file can still contain zero matching rows.

---

## Optimize for customer lookups

### Cell 3 — Rewrite eligible files and repeat the lookup

```python
spark.sql(f"OPTIMIZE {table}").collect()
after_optimize = inspect_layout()

if before_optimize is not None and after_optimize is not None:
    print("Original files replaced:", len(before_optimize - after_optimize))

spark.sql(lookup_sql).show()
```

| What to check | Expected observation |
|---|---|
| Customer filter result | Still **8 orders** |
| Physical layout | A rewrite replaces some active file names |
| File skipping | Compare the customer-filter candidate count and fraction. The lab is designed for tighter customer ranges after optimization, but exact counts vary with the runtime and output sizing. |

If you get only one output file, there’s little room to show skipping. You can still verify the rewrite with active file names and confirm the query result stayed the same.

---

## Change the key

The main workload now filters by `order_date`. Predict which step changes the configured key and which step changes the stored files.

```mermaid
flowchart LR
    A["ALTER to date key"] --> B["Metadata changes now"]
    A --> C["Active files stay the same"]
    C -->|"OPTIMIZE FULL"| D["Files reclustered by date"]
```

### Cell 4 — Change metadata and inspect the same files

```python
spark.sql(f"ALTER TABLE {table} CLUSTER BY (order_date)").collect()
after_alter = inspect_layout()

if after_optimize is not None and after_alter is not None:
    print("Same active files after ALTER:", after_alter == after_optimize)

date_sql = f"""
    SELECT count(*) AS orders_on_nov_3
    FROM {table} WHERE order_date = DATE '2026-11-03'
"""
spark.sql(date_sql).show()
```

**Expected.** Configured key `order_date` · same active files **True** · still **8,192 orders** on 3 November. Changing the key records a new table version. The live Parquet files keep their current layout at this step.

### Cell 5 — Recluster the table with the new key

```python
spark.sql(f"OPTIMIZE {table} FULL").collect()
after_full = inspect_layout()

if after_alter is not None and after_full is not None:
    print("Files replaced by FULL:", len(after_alter - after_full))

spark.sql(date_sql).show()
```

**Expected.** The date query still returns **8,192 orders**. Compare the date-filter candidates before and after the rewrite. File names can change even when the **number** of active files stays the same.

| Action | Configured key | What happens to existing files |
|---|---|---|
| `ALTER TABLE … CLUSTER BY` | Changes immediately | Active files stay the same |
| `OPTIMIZE` | Uses the current key | Rewrites eligible files. Some may retain the prior layout. |
| `OPTIMIZE … FULL` | Uses the current key | Reconsiders the whole table, including files clustered using the old key |

---

### Compare the two filters

One local Spark and Delta run produced the following candidate counts. Use your lab output to make the same comparison.

| Checkpoint | Customer filter | Date filter |
|---|---:|---:|
| Before the first optimization | 8 of 8 | 8 of 8 |
| After clustering by customer | 1 of 17 | 17 of 17 |
| Immediately after switching keys | 1 of 17 | 17 of 17 |
| After reclustering by date | 16 of 16 | 4 of 16 |

After the rewrite, the file statistics ruled out more files for the date filter and fewer for the customer filter. Choose the key for the filters your workload actually uses.

## Decide when to optimize

```mermaid
flowchart LR
    A["New or changed data"] --> B{"Enough data to justify a rewrite?"}
    B -->|Yes| C["Run OPTIMIZE"]
    B -->|No| D["Wait for another batch"]
    D --> A
```

There’s **no fixed clustering interval**. On Runtime 2.0, a nightly orders load can start with `OPTIMIZE` after the load. For streaming or frequent small batches, pick a schedule based on the volume added, query needs, and rewrite cost. Runtime 2.0 can detect overlapping file ranges **during** `OPTIMIZE`. You still decide how to trigger maintenance. Reserve `FULL` for a deliberate table-wide rewrite, such as after a major key change.

## Check your understanding

1. Two pipelines merge orders for distinct regions at the same time. When would you choose partitioning?
2. Why do the file names stay the same immediately after `ALTER TABLE … CLUSTER BY`?
3. If Fabric can automatically detect overlapping files, who picks the clustering columns?

## FAQ

**Does Fabric auto-select clustering keys from my queries?**  
In Fabric Lakehouse Spark, you specify them. Start with the columns used most often in selective filters. Azure Databricks offers `CLUSTER BY AUTO` on eligible managed tables, where the platform can choose keys from workload history.

**Can I enable liquid clustering on an existing partitioned table?**  
The two layouts are incompatible on one table. If you decide to migrate, create an unpartitioned clustered replacement, copy and validate the data, then switch readers and writers to it.

**Do I need a full recluster after every key change?**  
Use normal `OPTIMIZE` when a gradual transition is acceptable. Use `OPTIMIZE … FULL` when you need a table-wide pass under the new key and the rewrite cost is justified.

**Can I use Runtime 1.3 for the same lesson?**  
It supports basic liquid clustering, but its optimization can rewrite already clustered files much more aggressively, especially in small tables. Use Runtime 2.0 for incremental clustering and the `FULL` exercise.

**Did optimization change or delete any orders?**  
The commands reorganize files. The query counts verify that the lab’s logical results stay the same. File skipping depends on filters and file ranges, so fewer files overall does not by itself demonstrate better clustering.

## References

- [Microsoft Learn — Liquid clustering](https://learn.microsoft.com/en-us/fabric/data-engineering/liquid-clustering)
- [Microsoft Learn — Partitioning](https://learn.microsoft.com/en-us/fabric/data-engineering/delta-lake-partitioning)
- [Microsoft Learn — Z-Order](https://learn.microsoft.com/en-us/fabric/data-engineering/delta-lake-z-order)
- [Microsoft Learn — Table compaction and OPTIMIZE FULL](https://learn.microsoft.com/en-us/fabric/data-engineering/table-compaction)
- [Microsoft Learn — File-size tuning](https://learn.microsoft.com/en-us/fabric/data-engineering/tune-file-size)
- [Microsoft Learn — Lakehouse explorer and notebook setup](https://learn.microsoft.com/en-us/fabric/data-engineering/navigate-lakehouse-explorer)
- [Microsoft Learn — Fabric Spark runtimes](https://learn.microsoft.com/en-us/fabric/data-engineering/runtime)
- [Microsoft Learn — Azure Databricks automatic key selection](https://learn.microsoft.com/en-us/azure/databricks/delta/clustering#automatic-liquid-clustering)
