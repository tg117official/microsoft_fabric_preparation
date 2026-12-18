# Session 20 — Silver Order Lines and Data Quality in Production

**60 minutes · Lakehouse · Notebook · Delta · Dataflow Gen2**

## Today at a glance

**The problem**

- In the PySpark shell, the rules live in cells and the rejected rows disappear.
- A real run needs rules it can read, rejected rows it keeps, a gate that stops a bad run, and a safe rerun. A row that fails today can pass tomorrow, when the data it was missing arrives.

**Three approaches, one after the other**

| Approach | What it does | What you see |
|---|---|---|
| **1. One cell for each rule.** Step 2. | Runs the lab's rules on the real tables and prints the rejects. | Rule 26 rejects 2 items, Rule 32 rejects 1. Nothing is saved. |
| **2. Rules in a table, saved rejects, a gate, a safe write.** Steps 3–5. | Rules in a table, one function, saved rejects, `MERGE`, and a watermark. | Run 1: 12 lines, 6 quarantine rows for 5 items, and a gate that stops a run at 10%. Run 2 reads 2 rows. A rerun reads 0. |
| **3. Replay.** Steps 6–7. | Checks the quarantine rows again against today's reference data. | A late variant arrives. Silver has 14 lines, and the layers reconcile: 19 = 1 + 4 + 14. |

| Time | What you do | Section |
|---|---|---|
| 0–3 min | Read the plan | This page |
| 3–10 min | Create the Lakehouse, the notebook, and the Bronze tables | [Step 1](#step-1--create-the-lakehouse-and-the-bronze-tables) |
| 10–13 min | Approach 1: one cell for each rule | [Step 2](#step-2--run-the-rules-one-cell-at-a-time) |
| 13–20 min | Approach 2: put the rules in a table | [Step 3](#step-3--put-the-rules-in-a-table) |
| 20–32 min | Approach 2: run 1, with a gate | [Step 4](#step-4--run-1-build-check-and-write) |
| 32–39 min | Approach 2: run 2 and a rerun | [Step 5](#step-5--run-2-and-a-rerun) |
| 39–46 min | Approach 3: late data and replay | [Step 6](#step-6--late-data-and-replay) |
| 46–51 min | Match every layer | [Step 7](#step-7--reconcile-the-layers) |
| 51–60 min | The same job in Dataflow Gen2 | [Step 8](#step-8--the-same-job-in-dataflow-gen2) |

## What you will build

| Object | What it is | Why it exists |
|---|---|---|
| `lh_ecomsphere_s20`, `nb_s20_silver_order_line` | Lakehouse, notebook | Hold the tables and the code |
| Five `dbo.bronze_*` tables | Input | Several versions of some rows |
| `meta.dq_rule` | The rules | One row each |
| `quarantine.order_item` | The **quarantine** | Rejected rows, with the rule and the reason |
| `dbo.silver_data_quality_audit` | The **audit** | One row for each rule in each run |
| `dbo.silver_order_line` | Silver | One row for each `order_item_id` |
| `meta.silver_watermark` | The watermark | The newest Bronze row that a run has read |

| Term | What it means |
|---|---|
| **Gate** | A check before the write. If too many items failed, the run stops and writes nothing. |
| **Replay** | Checking the quarantined rows again, after the data they were missing has arrived. |

The lab's rules keep their numbers (Rule 26, Rule 32). This lesson doesn't explain them again.

## What you need

| Item | Value in this lesson | Where you get it |
|---|---|---|
| Fabric workspace | A workspace on an active Trial or paid capacity | Your own workspace, or the class workspace |

Nothing else: the notebook writes its own Bronze data.

---

## Exercise

### Step 1 — Create the Lakehouse and the Bronze tables

**Why:** the rules need rows to check. A seed cell writes five Bronze tables with the lab's problems: repeated versions, a soft delete, a second payment, and five bad items.

#### 1a — Create the Lakehouse and the notebook

**Who:** you.  
**Starting state:** an empty workspace for today.

1. In your workspace, select **+ New item**, then search for and select **Lakehouse**.
2. Set the fields below.

   | Field | Value | Why |
   |---|---|---|
   | Name | `lh_ecomsphere_s20` | |
   | **Lakehouse schemas** | Leave selected | Lets you name tables `dbo.<table>`, `meta.<table>`, and `quarantine.<table>` |
   | **Sensitivity label** | Leave as it is, if the list appears | |

3. Select **Create**.
4. In the ribbon, select **Open notebook → New notebook**. Rename it `nb_s20_silver_order_line`.

#### 1b — Write the Bronze tables

**Starting state:** an empty notebook. The Lakehouse has no tables.

Each code block below is one notebook cell. Add a new cell for each block, in order, and run it.

1. In the first cell, run the code below. It holds two values you change by hand: the run's name, and the share of items that may fail.

```python
# Parameters: change these by hand before each run
run_id = "run_001"
max_reject_pct = 35
```

2. Add a cell and run the code below. It imports the tools and creates the schemas.

```python
# Setup: imports, time zone, and the three schemas
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from functools import reduce

spark.conf.set("spark.sql.session.timeZone", "UTC")
for schema in ["dbo", "meta", "quarantine"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
```

3. Add a cell and run the code below. It defines `seed`, which writes one Bronze table, plus a soft-deleted row for each entry in `gone`.

```python
# Setup: seed writes one Bronze table
def seed(table, cols, rows, ingest, gone=()):
    data = [r + (False,) for r in rows] + [r + (True,) for r in gone]
    df = spark.createDataFrame(data, cols + ["is_deleted"])
    df = df.withColumn("updated_at", F.to_timestamp(F.concat(F.lit("2026-12-09 "), "updated_at", F.lit(":00"))))
    for c in cols:
        if c.endswith("_id") or c == "quantity":
            df = df.withColumn(c, F.col(c).cast("int"))
        if c in ("unit_price", "total_amount"):
            df = df.withColumn(c, F.col(c).cast("decimal(12,2)"))
    df.withColumn("_ingest_ts", F.lit(ingest).cast("timestamp")).write.format("delta").mode("overwrite").saveAsTable(table)
```

4. Add a cell and run the code below. It drops every table this lesson creates, then writes the five Bronze tables.

```python
# Seed: drop every table this lesson creates, then write the five Bronze tables
for t in ["dbo.bronze_order_item", "dbo.bronze_orders", "dbo.bronze_payment", "dbo.bronze_shipment",
          "dbo.bronze_product_variant", "dbo.silver_order_line", "dbo.silver_data_quality_audit",
          "meta.dq_rule", "meta.silver_watermark", "quarantine.order_item"]:
    spark.sql(f"DROP TABLE IF EXISTS {t}")

load1 = "2026-12-09 12:00:00"

seed("dbo.bronze_product_variant", ["variant_id", "updated_at"],
     [(1, "09:00"), (2, "09:01"), (3, "09:02"), (4, "09:03"), (5, "09:04"), (6, "09:05")], load1)

seed("dbo.bronze_orders", ["order_id", "total_amount", "updated_at"],
     [(1001, 120.00, "09:00"), (1002, 250.00, "09:01"), (1003, 450.00, "09:02"), (1004, 325.00, "09:03"),
      (1005, 99.50, "09:04"), (1006, 175.00, "09:05"), (1007, 860.00, "09:06"), (1008, 70.00, "09:07"),
      (1009, 640.00, "09:08"), (1010, 199.99, "09:09"), (1003, 450.00, "11:20"), (1011, 300.00, "11:00"),
      (1013, 20.00, "11:12")], load1)

seed("dbo.bronze_payment", ["payment_id", "order_id", "payment_status", "updated_at"],
     [(1, 1002, "CAPTURED", "09:01"), (2, 1004, "CAPTURED", "09:03"), (3, 1007, "CAPTURED", "09:06"),
      (4, 1006, "PENDING", "09:05"), (5, 1004, "FAILED", "09:10")], load1)

seed("dbo.bronze_shipment", ["shipment_id", "order_id", "shipment_status", "updated_at"],
     [(1, 1004, "SHIPPED", "09:01"), (2, 1007, "DELIVERED", "09:03"), (3, 1002, "SHIPPED", "09:06"),
      (4, 1004, "DELIVERED", "09:30")], load1)

seed("dbo.bronze_order_item", ["order_item_id", "order_id", "variant_id", "quantity", "unit_price", "updated_at"],
     [(1, 1001, 1, 1, 120.00, "09:00"), (2, 1002, 2, 2, 125.00, "09:01"), (3, 1003, 3, 3, 150.00, "09:02"),
      (4, 1004, 4, 1, 175.00, "09:03"), (5, 1004, 5, 2, 75.00, "09:04"), (6, 1005, 3, 1, 99.50, "09:05"),
      (7, 1006, 4, 1, 175.00, "09:06"), (8, 1007, 1, 5, 172.00, "09:07"), (9, 1008, 5, 1, 70.00, "09:08"),
      (10, 1009, 2, 4, 160.00, "09:09"), (11, 1010, 6, 3, 35.00, "09:10"), (12, 1010, 5, 1, 94.99, "09:11"),
      (2, 1002, 2, 2, 130.00, "11:00"), (5, 1004, 5, 2, 75.00, "09:04"),
      (13, 1011, 1, 2, 150.00, "11:10"), (14, None, 2, 1, 50.00, "11:11"), (15, 1099, 3, 1, 60.00, "11:12"),
      (16, 1011, 1, 0, 40.00, "11:13"), (17, 1011, 2, 1, -10.00, "11:14"), (18, 1013, 99, 1, 20.00, "11:15")],
     load1, gone=[(9, 1008, 5, 1, 70.00, "11:05")])
```

5. Add a cell and run the code below. It prints the rows and the distinct keys of two Bronze tables.

```python
# Profile: rows against distinct keys
for table, key in [("bronze_order_item", "order_item_id"), ("bronze_orders", "order_id")]:
    df = spark.table(f"dbo.{table}")
    print(f"{table}: {df.count()} rows, {df.select(key).distinct().count()} distinct {key}")
```

**Expected:** more rows than keys, because Bronze keeps every version.

```text
bronze_order_item: 21 rows, 18 distinct order_item_id
bronze_orders: 13 rows, 12 distinct order_id
```

> [!TIP]
> If the notebook session restarts, run the cells whose first line starts with `# Parameters` or `# Setup` again, from the top. Don't run the `# Seed` cell again unless you want to start over.

### Step 2 — Run the rules one cell at a time

**Who:** you.  
**Starting state:** `dbo.bronze_order_item` holds 21 rows. `dbo.bronze_orders` holds 12 order IDs. The `quarantine` schema has no tables.  
**Why:** this is how the lab ran a rule. See what is missing.

1. Add a cell and run the code below. It runs Rule 26 (an item's order must exist) and Rule 32 (a quantity must be above zero). Each splits the items into `valid_df` and `invalid_df`. A missing value is a failure.

```python
# Lab rules: Rule 26 and Rule 32, as in the lab
item_df = spark.table("dbo.bronze_order_item")
order_ids = spark.table("dbo.bronze_orders").select("order_id").distinct()
valid_df = item_df.join(order_ids, "order_id", "left_semi")
invalid_df = item_df.join(order_ids, "order_id", "left_anti")
print("Rule 26 | valid:", valid_df.count(), "| invalid:", invalid_df.count())
invalid_df.select("order_item_id", "order_id").show()

ok = F.coalesce(F.col("quantity") > 0, F.lit(False))
valid_df, invalid_df = item_df.filter(ok), item_df.filter(~ok)
print("Rule 32 | valid:", valid_df.count(), "| invalid:", invalid_df.count())
invalid_df.select("order_item_id", "quantity").show()
print("tables in quarantine:", spark.sql("SHOW TABLES IN quarantine").count())
```

**Expected:** Rule 26: `valid: 19 | invalid: 2`, items 14 and 15. Rule 32: `valid: 20 | invalid: 1`, item 16. `tables in quarantine: 0`.

The rejects were only printed. The rules are in the code, nothing counts the failures, and the next run starts from nothing.

### Step 3 — Put the rules in a table

**Who:** you.  
**Starting state:** Bronze holds 21 item rows for 18 items. `meta.dq_rule` doesn't exist.  
**Why:** when the rules are rows in a table, one function applies all of them, a new rule is a new row, and the audit can count each rule.

1. Add a cell and run the code below. It writes the rule table. `param` is the value to compare with, or the name of a reference list. A missing value is a failure, as in the lab.

```python
# Rules: one row for each rule, held in a table
rule_rows = [
    ("R10a", 10, "Completeness",         "not_null",     "order_id",   None,       "critical", "order_id is missing"),
    ("R10b", 10, "Completeness",         "not_null",     "variant_id", None,       "critical", "variant_id is missing"),
    ("R26",  26, "Referential Integrity", "exists_in",    "order_id",   "orders",   "critical", "the order does not exist"),
    ("R27",  27, "Referential Integrity", "exists_in",    "variant_id", "variants", "critical", "the variant does not exist"),
    ("R32",  32, "Domain & Range",        "greater_than", "quantity",   "0",        "critical", "quantity must be greater than 0"),
    ("R33",  33, "Domain & Range",        "at_least",     "unit_price", "0",        "critical", "unit_price must not be negative"),
]
(spark.createDataFrame(rule_rows, "rule_id STRING, lab_rule INT, category STRING, rule_type STRING, column_name STRING, param STRING, severity STRING, dq_reason STRING")
    .withColumn("is_active", F.lit(True))
    .write.format("delta").mode("overwrite").saveAsTable("meta.dq_rule"))
spark.table("meta.dq_rule").select("rule_id", "rule_type", "column_name", "param", "severity").orderBy("rule_id").show(truncate=False)
```

**Expected:** six rows, R10a to R33.

2. Add a cell and run the code below. It defines three helpers: `one_per` (the first row of each key), `latest_version` (the newest version, Rule 21: by `updated_at`, then `_ingest_ts`, then a hash for ties), and `failed_rows` (the rows that fail one rule).

```python
# Setup: one_per, latest_version, and failed_rows
def one_per(df, key, *order):
    w = Window.partitionBy(key).orderBy(*order)
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")

def latest_version(df, key):
    return one_per(df, key, F.col("updated_at").desc(), F.col("_ingest_ts").desc(), F.hash(*df.columns).desc())

def failed_rows(df, rule, refs):
    col = F.col(rule.column_name)
    if rule.rule_type == "exists_in":
        return df.join(refs[rule.param], col == F.col("ref_key"), "left_anti")
    limit = F.lit(rule.param).cast("decimal(14,2)")
    ok = {"not_null": col.isNotNull(), "greater_than": col > limit, "at_least": col >= limit}[rule.rule_type]
    return df.filter(~F.coalesce(ok, F.lit(False)))
```

3. Add a cell and run the code below. It keeps the latest version of each item and counts the soft-deleted ones.

```python
# Latest: the latest version of each item
items = latest_version(spark.table("dbo.bronze_order_item"), "order_item_id")
print("latest rows:", items.count(), "| soft deleted:", items.filter("is_deleted").count())
```

**Expected:** `latest rows: 18 | soft deleted: 1`. The 3 older versions are not failures. They stay in Bronze as history.

### Step 4 — Run 1: build, check, and write

**Why:** this step runs the rules on the real items, keeps what fails, and stops the run if too much fails. It writes Silver in a way that is safe to repeat.

#### 4a — You: build the lines

**Who:** you.  
**Starting state:** `meta.dq_rule` holds 6 rules, and the helpers exist. Silver, quarantine, the audit, and the watermark don't exist.

1. Add a cell and run the code below. It creates the four result tables. The **watermark** is the time of the newest Bronze row that a run has read. It starts at 1900, so the first run reads everything.

```python
# Tables: create Silver, quarantine, the audit, and the watermark
spark.sql("""CREATE TABLE IF NOT EXISTS dbo.silver_order_line (
    order_item_id INT, order_id INT, variant_id INT, quantity INT, unit_price DECIMAL(12,2), line_amount DECIMAL(14,2),
    payment_status STRING, shipment_status STRING, row_hash STRING,
    source_updated_at TIMESTAMP, _ingest_ts TIMESTAMP, pipeline_run_id STRING) USING DELTA""")
spark.sql("""CREATE TABLE IF NOT EXISTS quarantine.order_item (
    order_item_id INT, dq_rule STRING, dq_reason STRING, severity STRING, raw_row STRING,
    run_id STRING, failed_at TIMESTAMP, resolved_at TIMESTAMP, resolved_run_id STRING) USING DELTA""")
spark.sql("""CREATE TABLE IF NOT EXISTS dbo.silver_data_quality_audit (
    run_id STRING, run_ts TIMESTAMP, rule_id STRING, lab_rule INT, category STRING, severity STRING,
    checked_rows INT, failed_rows INT, failure_pct DOUBLE, status STRING) USING DELTA""")
spark.sql("CREATE TABLE IF NOT EXISTS meta.silver_watermark (last_ingest_ts TIMESTAMP, run_id STRING) USING DELTA")
if spark.table("meta.silver_watermark").count() == 0:
    spark.sql("INSERT INTO meta.silver_watermark VALUES (TIMESTAMP'1900-01-01 00:00:00', 'none')")
```

2. Add a cell and run the code below. It defines `load_context`, which reads the orders and variants, and reduces payments and shipments to one row for each order (Rule 40): the latest captured payment, or else the latest attempt, and the latest shipment.

```python
# Setup: load_context returns the reference data, with one payment and one shipment for each order
def load_context():
    live = lambda name, key: latest_version(spark.table(f"dbo.{name}"), key).filter("NOT is_deleted")
    payment = one_per(live("bronze_payment", "payment_id"), "order_id",
                      (F.col("payment_status") == "CAPTURED").desc(), F.col("updated_at").desc())
    shipment = one_per(live("bronze_shipment", "shipment_id"), "order_id", F.col("updated_at").desc())
    return live("bronze_orders", "order_id"), live("bronze_product_variant", "variant_id"), payment, shipment
```

3. Add a cell and run the code below. It defines `build_lines`, which joins the payment and shipment, computes `line_amount`, and stops if a join made a second row for any item.

```python
# Setup: build_lines makes the Silver rows
def build_lines(valid, payment, shipment, run_id):
    lines = (valid
        .join(payment.select("order_id", "payment_status"), "order_id", "left")
        .join(shipment.select("order_id", "shipment_status"), "order_id", "left")
        .withColumn("line_amount", (F.col("quantity") * F.col("unit_price")).cast("decimal(14,2)"))
        .withColumn("row_hash", F.sha2(F.concat_ws("|", "quantity", "unit_price", "payment_status", "shipment_status"), 256))
        .withColumn("pipeline_run_id", F.lit(run_id)))
    assert lines.count() == lines.select("order_item_id").distinct().count(), "a join made a second row for an item"
    return lines.select("order_item_id", "order_id", "variant_id", "quantity", "unit_price", "line_amount", "payment_status",
                        "shipment_status", "row_hash", F.col("updated_at").alias("source_updated_at"), "_ingest_ts", "pipeline_run_id")
```

4. Add a cell and run the code below. It reads only the Bronze rows newer than the watermark, keeps the latest version of each item, and sets the soft-deleted ones aside.

```python
# Build: read the new Bronze rows and keep the latest version of each item
batch = spark.table("dbo.bronze_order_item").filter("_ingest_ts > (SELECT MAX(last_ingest_ts) FROM meta.silver_watermark)")
items = latest_version(batch, "order_item_id")
candidates = items.filter("NOT is_deleted")
deleted = items.filter("is_deleted")
orders, variants, payment, shipment = load_context()
print(f"read {batch.count()} new Bronze rows | latest versions {items.count()} | soft deleted {deleted.count()}")
```

**Expected:** `read 21 new Bronze rows | latest versions 18 | soft deleted 1`.

#### 4b — You: check the rules and run the gate

**Starting state:** `candidates` holds 17 items. Nothing is written yet.

1. Add a cell and run the code below. It defines `check_items`, which applies every active rule and returns the failures, one audit row for each rule, and the count checked. Each failure keeps the whole Bronze row as JSON in `raw_row`.

```python
# Setup: check_items applies every active rule
def check_items(items, orders, variants, run_id):
    refs = {"orders": orders.select(F.col("order_id").alias("ref_key")),
            "variants": variants.select(F.col("variant_id").alias("ref_key"))}
    checked, parts, audit = items.count(), [], []
    for r in spark.table("meta.dq_rule").filter("is_active").collect():
        bad = failed_rows(items, r, refs)
        n = bad.count()
        parts.append(bad.select("order_item_id", F.lit(r.rule_id).alias("dq_rule"), F.lit(r.dq_reason).alias("dq_reason"),
                                F.lit(r.severity).alias("severity"), F.to_json(F.struct(*items.columns)).alias("raw_row")))
        audit.append((run_id, r.rule_id, r.lab_rule, r.category, r.severity, checked, n,
                      round(100 * n / checked, 1) if checked else 0.0, "FAILED" if n else "PASSED"))
    return reduce(lambda a, b: a.unionByName(b), parts), audit, checked
```

2. In the **Parameters** cell, change `max_reject_pct` to `10`. Run the cell.  
   *Ten percent is stricter than this data can meet, so you can see the gate stop a run.*
3. Add a cell and run the code below. It runs the check, works out the share of items that failed a rule, and raises an error if the share is above `max_reject_pct`.

```python
# Check: apply the rules, then run the gate
failures, audit_rows, checked = check_items(candidates, orders, variants, run_id)
rejected = failures.select("order_item_id").distinct().count()
pct = round(100 * rejected / checked, 1) if checked else 0.0
print(f"checked {checked} | rejected {rejected} ({pct}%) | rule failures {failures.count()}")
if pct > max_reject_pct:
    raise RuntimeError(f"Gate: {pct}% of the items failed a rule, more than the {max_reject_pct}% allowed. Nothing was written.")
```

**Expected:** `checked 17 | rejected 5 (29.4%) | rule failures 6`, then the error `Gate: 29.4% of the items failed ...`. Item 14 breaks two rules, so 5 items have 6 rule failures. Nothing was written, so the run is safe to repeat.

4. In the **Parameters** cell, change `max_reject_pct` back to `35`. Run the cell.
5. Run the **Check** cell again.

**Expected:** the same first line, and no error.

#### 4c — You: write the results

**Starting state:** `failures` holds 6 rule failures for 5 items. The gate passed.

1. Add a cell and run the code below. It defines `write_rejects`. Quarantine uses `MERGE` on the item and the rule, so a rerun adds no rows. The audit replaces the rows of the same `run_id`.

```python
# Setup: write_rejects saves the quarantine rows and the audit rows
def write_rejects(failures, audit_rows, run_id):
    (failures.withColumn("run_id", F.lit(run_id)).withColumn("failed_at", F.current_timestamp())
        .withColumn("resolved_at", F.lit(None).cast("timestamp")).withColumn("resolved_run_id", F.lit(None).cast("string"))
        .select("order_item_id", "dq_rule", "dq_reason", "severity", "raw_row", "run_id", "failed_at", "resolved_at", "resolved_run_id")
        .createOrReplaceTempView("new_rejects"))
    spark.sql("""MERGE INTO quarantine.order_item t USING new_rejects s
                 ON t.order_item_id = s.order_item_id AND t.dq_rule = s.dq_rule
                 WHEN NOT MATCHED THEN INSERT *""")
    (spark.createDataFrame(audit_rows, "run_id STRING, rule_id STRING, lab_rule INT, category STRING, severity STRING, checked_rows INT, failed_rows INT, failure_pct DOUBLE, status STRING")
        .withColumn("run_ts", F.current_timestamp())
        .select("run_id", "run_ts", "rule_id", "lab_rule", "category", "severity", "checked_rows", "failed_rows", "failure_pct", "status")
        .write.format("delta").mode("overwrite").option("replaceWhere", f"run_id = '{run_id}'").saveAsTable("dbo.silver_data_quality_audit"))
```

2. Add a cell and run the code below. It defines `merge_silver`. A matching line is updated only when the incoming version is not older and its values differ. A soft-deleted item removes its line if there is one, and does nothing if there isn't.

```python
# Setup: merge_silver writes Silver so that a rerun changes nothing
def merge_silver(lines, gone=None):
    lines.createOrReplaceTempView("new_lines")
    spark.sql("""MERGE INTO dbo.silver_order_line t USING new_lines s ON t.order_item_id = s.order_item_id
                 WHEN MATCHED AND s.source_updated_at >= t.source_updated_at AND s.row_hash <> t.row_hash THEN UPDATE SET *
                 WHEN NOT MATCHED THEN INSERT *""")
    if gone is not None:
        gone.createOrReplaceTempView("gone_items")
        spark.sql("""MERGE INTO dbo.silver_order_line t USING gone_items s ON t.order_item_id = s.order_item_id
                     WHEN MATCHED AND s.updated_at >= t.source_updated_at THEN DELETE""")
```

3. Add a cell and run the code below. It saves the rejects, merges the passed lines into Silver, and only then moves the watermark.

```python
# Write: save the rejects, merge the lines into Silver, then move the watermark
write_rejects(failures, audit_rows, run_id)
valid = candidates.join(failures.select("order_item_id").distinct(), "order_item_id", "left_anti")
merge_silver(build_lines(valid, payment, shipment, run_id), deleted)
(batch.agg(F.max("_ingest_ts").alias("last_ingest_ts")).filter("last_ingest_ts IS NOT NULL")
    .withColumn("run_id", F.lit(run_id)).write.format("delta").mode("append").saveAsTable("meta.silver_watermark"))
```

4. Add a cell and run the code below. It shows Silver, quarantine, this run's audit rows, and order 1004.

```python
# Result: Silver, quarantine, the audit, and one order with two payments and two shipments
spark.sql("SELECT COUNT(*) AS silver_rows, COUNT(DISTINCT order_item_id) AS distinct_items FROM dbo.silver_order_line").show()
spark.sql("SELECT order_item_id, dq_rule, dq_reason FROM quarantine.order_item ORDER BY order_item_id, dq_rule").show(truncate=False)
spark.sql("SELECT rule_id, checked_rows, failed_rows, failure_pct FROM dbo.silver_data_quality_audit WHERE run_id = 'run_001' ORDER BY rule_id").show()
spark.sql("SELECT order_item_id, line_amount, payment_status, shipment_status FROM dbo.silver_order_line WHERE order_id = 1004 ORDER BY 1").show()
```

**Expected:**

| Result | What you see |
|---|---|
| Silver | `silver_rows` 12 and `distinct_items` 12: one row for each item |
| Quarantine | 6 rows: item 14 (R10a, R26), 15 (R26), 16 (R32), 17 (R33), 18 (R27) |
| Audit | 6 rows, out of 17 items checked. Failed: R10a 1, R10b 0, R26 2, R27 1, R32 1, R33 1 |
| Order 1004 | Items 4 and 5, once each, with `CAPTURED` and `DELIVERED`. The failed payment and the first shipment made no extra lines. |

Order 1004 has 2 items, 2 payments, and 2 shipments. Joined as they are, it would give 2 × 2 × 2 = 8 rows. `load_context` keeps one payment and one shipment for each order before the join.

### Step 5 — Run 2 and a rerun

**Who:** you.  
**Starting state:** Silver holds 12 lines. Quarantine holds 6 rows. The watermark is `2026-12-09 12:00:00`. Bronze holds 21 item rows.  
**Why:** a real run reads only what is new. Run 2 brings a new item and a late, older version of item 2, which must not replace the newer one.

1. Add a cell and run the code below. It adds the second load to Bronze: order 1012, its item 19, and the older version of item 2.

```python
# Run 2 data: new rows arrive in Bronze
spark.sql("INSERT INTO dbo.bronze_orders VALUES (1012, 80.00, TIMESTAMP'2026-12-10 07:50:00', false, TIMESTAMP'2026-12-10 08:00:00')")
spark.sql("INSERT INTO dbo.bronze_order_item VALUES (19, 1012, 2, 1, 80.00, TIMESTAMP'2026-12-10 07:51:00', false, TIMESTAMP'2026-12-10 08:00:00')")
spark.sql("INSERT INTO dbo.bronze_order_item VALUES (2, 1002, 2, 2, 125.00, TIMESTAMP'2026-12-09 09:01:00', false, TIMESTAMP'2026-12-10 08:00:00')")
print("bronze_order_item rows:", spark.table("dbo.bronze_order_item").count())
```

**Expected:** `bronze_order_item rows: 23`.

2. In the **Parameters** cell, change `run_id` to `"run_002"`. Run the cell.
3. Run these cells, in order: **Build**, **Check**, **Write**.

**Expected:** **Build** prints `read 2 new Bronze rows | latest versions 2 | soft deleted 0`. **Check** prints `checked 2 | rejected 0 (0.0%) | rule failures 0`.

4. Add a cell and run the code below. It shows Silver by the run that wrote each line, and items 2 and 19.

```python
# Runs: Silver by run, and items 2 and 19
spark.sql("SELECT pipeline_run_id, COUNT(*) AS lines FROM dbo.silver_order_line GROUP BY 1 ORDER BY 1").show()
spark.sql("SELECT order_item_id, unit_price, line_amount, pipeline_run_id FROM dbo.silver_order_line WHERE order_item_id IN (2, 19) ORDER BY 1").show()
```

**Expected:** `run_001` 12 lines and `run_002` 1 line. Item 2 still has `unit_price` 130.00 and `line_amount` 260.00, written by `run_001`: the late 125.00 version didn't replace it. Item 19 has `line_amount` 80.00, written by `run_002`.

5. In the **Parameters** cell, change `run_id` to `"run_003"`. Run the cell.
6. Run the **Build**, **Check**, and **Write** cells again. Then run the **Runs** cell.

**Expected:** **Build** prints `read 0 new Bronze rows`. The counts by run are the same, 12 and 1. Nothing was read, so nothing was written twice.

### Step 6 — Late data and replay

**Who:** you.  
**Starting state:** Silver holds 13 lines. Quarantine holds 6 open rows, for items 14 to 18. Item 18 failed Rule 27 because variant 99 didn't exist.  
**Why:** data can arrive late. The parent row that was missing at run 1 shows up later, and the rows that waited for it sit in quarantine. A normal run reads only new rows, so it never looks at them again.

1. Add a cell and run the code below. It adds variant 99 to Bronze: the late data.

```python
# Late data: variant 99 arrives in Bronze
spark.sql("INSERT INTO dbo.bronze_product_variant VALUES (99, TIMESTAMP'2026-12-10 09:00:00', false, TIMESTAMP'2026-12-10 09:05:00')")
```

2. In the **Parameters** cell, change `run_id` to `"run_004"`. Run the cell.
3. Run the **Build** cell.

**Expected:** `read 0 new Bronze rows`. A normal run doesn't see item 18 again. It stays in quarantine.

4. Add a cell and run the code below. It is the first half of the replay. It takes the open quarantine rows, rebuilds each item from its `raw_row`, and applies the same rules against today's reference data.

```python
# Replay: check the open quarantine rows again
item_schema = "order_item_id INT, order_id INT, variant_id INT, quantity INT, unit_price DECIMAL(12,2), updated_at TIMESTAMP, is_deleted BOOLEAN, _ingest_ts TIMESTAMP"
open_rows = spark.table("quarantine.order_item").filter("resolved_at IS NULL")
held = open_rows.select(F.from_json("raw_row", item_schema).alias("r")).select("r.*").dropDuplicates(["order_item_id"])
orders, variants, payment, shipment = load_context()
failures, audit_rows, checked = check_items(held, orders, variants, run_id)
still_failing = failures.select("order_item_id").distinct()
passed = held.join(still_failing, "order_item_id", "left_anti")
print(f"held {checked} | still failing {still_failing.count()} | passed {passed.count()}")
```

**Expected:** `held 5 | still failing 4 | passed 1`. Item 18 now passes, because variant 99 exists.

5. Add a cell and run the code below. It is the second half. It saves the audit rows, merges the items that passed into Silver, stamps their quarantine rows, and prints two counts.

```python
# Replay: move the items that passed into Silver
write_rejects(failures, audit_rows, run_id)
merge_silver(build_lines(passed, payment, shipment, run_id))
ids = ",".join(str(r[0]) for r in passed.select("order_item_id").collect()) or "NULL"
spark.sql(f"UPDATE quarantine.order_item SET resolved_at = current_timestamp(), resolved_run_id = '{run_id}' WHERE resolved_at IS NULL AND order_item_id IN ({ids})")
print("silver_rows:", spark.table("dbo.silver_order_line").count(), "| open in quarantine:", spark.table("quarantine.order_item").filter("resolved_at IS NULL").count())
```

**Expected:** `silver_rows: 14 | open in quarantine: 5`. Item 18's row is resolved by `run_004`. The 5 open rows are for items 14 to 17.

6. In the **Parameters** cell, change `run_id` to `"run_005"`. Run the cell. Run the two **Replay** cells again.

**Expected:** `held 4 | still failing 4 | passed 0`, then `silver_rows: 14 | open in quarantine: 5`. A second replay changes nothing.

### Step 7 — Reconcile the layers

**Who:** you.  
**Starting state:** Silver holds 14 lines. Quarantine holds 4 open items and 1 resolved item. Bronze holds 23 item rows for 19 items.  
**Why:** a run that ended without an error can still lose or repeat rows. To **reconcile** is to match what one layer holds to what the next layer kept.

1. Add a cell and run the code below. It starts from the 19 items that Bronze holds, and subtracts the ones that left the flow on purpose.

```python
# Reconcile: Bronze items = soft deleted + open in quarantine + Silver
latest = latest_version(spark.table("dbo.bronze_order_item"), "order_item_id")
n_keys, n_gone = latest.count(), latest.filter("is_deleted").count()
n_open = spark.table("quarantine.order_item").filter("resolved_at IS NULL").select("order_item_id").distinct().count()
n_silver = spark.table("dbo.silver_order_line").count()
print(f"latest items in Bronze {n_keys} | soft deleted {n_gone} | open in quarantine {n_open} | in Silver {n_silver} | difference {n_keys - n_gone - n_open - n_silver}")
```

**Expected:** `latest items in Bronze 19 | soft deleted 1 | open in quarantine 4 | in Silver 14 | difference 0`. Every item is in exactly one place.

2. Add a cell and run the code below. It is Rule 36, a **warning**, not a failure. It lists the orders whose Silver lines don't add up to the order total.

```python
# Rule 36 (warning): orders whose lines do not add up to the order total
orders = latest_version(spark.table("dbo.bronze_orders"), "order_id").filter("NOT is_deleted")
sums = spark.table("dbo.silver_order_line").groupBy("order_id").agg(F.sum("line_amount").alias("lines_total"))
(orders.join(sums, "order_id", "left").withColumn("lines_total", F.coalesce("lines_total", F.lit(0).cast("decimal(14,2)")))
    .filter(F.abs(F.col("total_amount") - F.col("lines_total")) > 0.01)
    .select("order_id", "total_amount", "lines_total").show())
```

**Expected:** two orders. Order 1002 has total 250.00 and lines 260.00 (the corrected price). Order 1008 has total 70.00 and lines 0.00 (its only item was soft deleted). Both stay in Silver. A person decides what each one means.

### Step 8 — The same job in Dataflow Gen2

**Who:** you.  
**Starting state:** `dbo.bronze_order_item` holds 23 rows for 19 items. Silver holds 14 lines.  
**Why:** **Dataflow Gen2** is Fabric's low-code editor for cleaning data. The exam asks when to choose it and when to choose a notebook. Build a small one and see what it can and can't do.

1. In your workspace, select **+ New item**, then search for and select **Dataflow Gen2**.
2. In **Name**, enter `df_s20_order_item`. Leave every other setting as it is. Select **Create**.
3. Select **Get data**, then **More...**. Search for **Lakehouse** and select it. Select your Lakehouse `lh_ecomsphere_s20`, check the table `bronze_order_item` under `dbo`, and select **Create**.
4. Select the first column header, hold **Shift**, and select the last. Right-click a selected header and select **Remove duplicates**.
5. On the `quantity` header, open the filter arrow. Select **Number filters**, then **Greater than...**, enter `0`, and select **OK**.
6. In the **Query settings** pane on the right, scroll to the bottom and select **Choose data destination**. Select **Lakehouse**, then **Next**. Choose `lh_ecomsphere_s20` and the new table name `silver_order_line_dataflow`. Select **Next**, choose the update method **Replace**, and select **Save settings**.
7. Select **Publish** in the lower-right corner. Wait until the spinner beside the dataflow stops.
8. Back in your notebook, add a cell and run the code below. It counts the rows the dataflow wrote, and the distinct items.

```python
# Dataflow: what did the dataflow write?
df = spark.table("dbo.silver_order_line_dataflow")
print(df.count(), "rows,", df.select("order_item_id").distinct().count(), "distinct order_item_id")
```

**Expected:** `21 rows, 18 distinct order_item_id`. The dataflow removed the one exact repeat (item 5) and the zero-quantity row (item 16). It still holds several versions of items 2 and 9, keeps the soft-deleted version, and gives no reason for what it removed.

| | Notebook (this lesson) | Dataflow Gen2 |
|---|---|---|
| Rejected rows kept with a reason | Yes, in quarantine | No: a filtered row is gone |
| Rules held as data | Yes, `meta.dq_rule` | No: each rule is a query step |
| Rerun without repeating rows | `MERGE` and a watermark | Replace or append the whole table |

Use a dataflow for quick cleaning of one table. Use a notebook when the rules need state, reasons, or replay.

### Start again

1. Open `nb_s20_silver_order_line`. In the **Parameters** cell, set `run_id` to `"run_001"` and `max_reject_pct` to `35`. Run it.
2. Run the cells that start `# Setup`, then the **Seed** cell. It drops every table and writes the Bronze tables again.
3. To redo Step 4 or later, run the cells that start `# Rules`, `# Latest`, and `# Tables`, then continue from Step 4.
4. To repeat Step 8, delete the dataflow and the table `silver_order_line_dataflow`.

## Check your understanding

1. Item 18 failed Rule 27 in run 1. Why did run 2 not look at it again, and what did the replay read instead?
2. Order 1004 has 2 items, 2 payments, and 2 shipments. Which step keeps it at 2 lines, and what stops the run if that fails?
3. The gate was set to 10 and the run stopped. What was written?

## FAQ

<details>
<summary><b>Why is an older version of an item not quarantined?</b></summary>

An older version isn't a bad row. It is history, and Bronze keeps it. The lab's `invalid_df` for Rule 21 lists the versions that lost, to show them. In production they stay in Bronze. Quarantine is for rows that couldn't be trusted.

</details>

<details>
<summary><b>What if the payment or shipment changes but the item doesn't?</b></summary>

The run reads only new item rows, so a line keeps the payment and shipment details it was written with. To refresh them, a team also reads the lines of any order whose payment or shipment changed.

</details>

**Exam note.** DP-700 asks you to transform data with PySpark and SQL, to handle duplicate, missing, and late-arriving data, and to choose between Dataflow Gen2 and a notebook. Today you resolved duplicates with a window, reduced one-to-many tables before a join, kept rejected rows instead of dropping them, and replayed rows that waited for late data. DP-600 covers the same skills: resolve duplicate, missing, or null values, merge or join data, and convert data types.

## References

- [Delta Lake — `MERGE`](https://docs.delta.io/latest/delta-update.html#upsert-into-a-table-using-merge)
- [Delta Lake — Selective overwrite with `replaceWhere`](https://docs.delta.io/latest/delta-batch.html#selective-overwrite)
- [Fabric — What are Lakehouse schemas?](https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-schemas)
- [Fabric — Create your first Dataflow Gen2](https://learn.microsoft.com/en-us/fabric/data-factory/create-first-dataflow-gen2)
- [Fabric — Dataflow Gen2 default destination](https://learn.microsoft.com/en-us/fabric/data-factory/default-destination)
- [Fabric — Dataflow Gen2 data destinations and managed settings](https://learn.microsoft.com/en-us/fabric/data-factory/dataflow-gen2-data-destinations-and-managed-settings)
