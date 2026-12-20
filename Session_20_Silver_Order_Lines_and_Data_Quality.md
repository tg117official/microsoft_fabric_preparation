# Session 20 — Silver Order Lines and Data Quality in Production

**60 minutes · Lakehouse · Notebook · Delta · Dataflow Gen2**

## Understand the order data

A customer buys **two blue T-shirts in size M** and **one pair of black jeans in size 32**. That’s **one order, two order lines, and three units**.

| Term | Meaning in this exercise |
|---|---|
| **Order** | The whole purchase. Both lines share the same `order_id`. |
| **Product** | What the store sells, such as a T-shirt. |
| **Product variant** | A specific version of a product, such as a blue T-shirt in size M. Each variant has a `variant_id`. |
| **Order line (order item)** | One entry in the order. The blue T-shirts share one `order_item_id` and have a quantity of two. In this exercise, “item” means the order line. |

## What you will build

**Bronze** holds the source records, including repeated rows and earlier versions of an order line. **Silver** holds one current, validated row per accepted order line, with its payment and shipment status. **Quarantine** keeps lines that fail a rule, along with the reason.

## How the data moves

```mermaid
flowchart TD
    A["Bronze order items"] --> B["Select latest versions and set deleted items aside"]
    B --> C["Apply six quality rules"]
    C --> D{"Can the batch proceed?"}
    D -->|No| E["Stop the run"]
    D -->|Yes| F["Merge valid lines into Silver"]
    D -->|Yes| G["Save rejects in quarantine"]
    G --> H["Recheck after missing data arrives"]
    H -->|Item passes| F
    F --> I["Reconcile latest Bronze items"]
    G --> I
    B -->|Deleted items| I
```

- **Quality gate.** Before writing results, check how many order lines failed. If the share is above the limit you set, stop the run. If the batch passes, save valid lines to Silver and failed lines to quarantine.
- **Watermark.** After a successful write, save how far you read in Bronze. The next run uses this saved position to find newly ingested rows.
- **Replay.** A line may fail because related data is missing. For example, its product variant may be absent from the product catalog. Once the variant arrives, check the saved line again. If it passes, write it to Silver and mark the quarantine record resolved.
- **Reconciliation.** Check that the latest order lines in Bronze are accounted for across Silver, open quarantine, and lines marked deleted.

## Exercise map

Use a Fabric workspace on an active Trial or paid capacity. The notebook creates the sample Bronze data.

Each numbered code block is one Python cell. **Cell numbers refer to the labels in this lab.** Use the number and name when a step asks you to return to a cell.

| Step | What you will see |
|---|---|
| [1. Set up Bronze](#step-1--create-the-lakehouse-and-the-bronze-tables) | Inspect the raw order lines and see where versions repeat. |
| [2. Check two rules directly](#step-2--run-the-rules-one-cell-at-a-time) | Find lines with a missing order or an invalid quantity. |
| [3. Save the rules](#step-3--put-the-rules-in-a-table) | Put the checks in a table and identify the latest version of each line. |
| [4. Build Silver and quarantine](#step-4--run-1-build-check-and-write) | Decide whether the batch can proceed, then check the saved results. |
| [5. Load incrementally](#step-5--run-2-and-a-rerun) | Read new arrivals and keep the newer line when an old version arrives late. |
| [6. Replay an item](#step-6--late-data-and-replay) | Recheck a quarantined line after its missing product variant arrives. |
| [7. Reconcile the layers](#step-7--reconcile-the-layers) | Account for the latest order lines in Bronze. |
| [8. Try the two checks in Dataflow Gen2](#step-8--repeat-two-checks-in-dataflow-gen2) | Compare exact deduplication and quantity filtering with the Silver output. |

## Exercise

### Step 1 — Create the Lakehouse and the Bronze tables

Think of Bronze as a record of what arrived. An updated price can arrive as another row for the same order line. A deletion can also arrive as a row marked `is_deleted = true`. Both are useful when you trace a change later.

The exercise creates five Bronze tables. **Order items** hold the lines you’ll process. **Orders** and **product variants** tell you whether the references exist. **Payments** and **shipments** add status to the finished Silver lines.

#### 1a — Create the Lakehouse and the notebook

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

**Run Cells 01–06 once** in the new notebook. Cell 04 · Seed recreates this lab’s tables. Run it again only to reset the exercise.

1. In the first cell, run the code below. It holds two values you change by hand: the run's name, and the share of items that may fail.

**Cell 01 · Parameters**

```python
# Parameters: change these by hand before each run
run_id = "run_001"
max_reject_pct = 35
```

2. Add a cell and run the code below. It imports the tools and creates the schemas.

**Cell 02 · Import helpers and create schemas**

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

**Cell 03 · Define the Bronze seed helper**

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

**Cell 04 · Seed**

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

5. Read five rows from the saved Bronze item table, then check the row and key counts.

**Cell 05 · View saved Bronze rows**

```python
display(spark.sql("""
    SELECT * FROM dbo.bronze_order_item
    ORDER BY order_item_id, updated_at
    LIMIT 5
"""))
```

Look for both versions of item `2` in the sample.

**Cell 06 · Profile Bronze rows and keys**

```python
# Profile: rows against distinct keys
for table, key in [("bronze_order_item", "order_item_id"), ("bronze_orders", "order_id")]:
    df = spark.table(f"dbo.{table}")
    print(f"{table}: {df.count()} rows, {df.select(key).distinct().count()} distinct {key}")
```

**Expected:** 21 Bronze item rows for 18 distinct item IDs. Bronze keeps repeated and older versions so you can trace what arrived.

```text
bronze_order_item: 21 rows, 18 distinct order_item_id
bronze_orders: 13 rows, 12 distinct order_id
```

> [!TIP]
> If the notebook session restarts, run the cells whose first line starts with `# Parameters` or `# Setup` again, from the top. Don't run the `# Seed` cell again unless you want to start over.

### Step 2 — Run the rules one cell at a time

Start with two questions you can answer from the data. **Does the line belong to a real order?** Check its `order_id` against the orders table. **Does the line have a positive quantity?** Check the value on the line itself.

This step displays which rows pass and fail. In Step 3 you’ll save the rule definitions so they can be applied together.

Run the two checks on Bronze. **Rule 26** checks that the order exists. **Rule 32** checks that the quantity is greater than zero. A missing value fails the check.

**Cell 07 · Run two rules directly**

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

| Rule | Valid rows | Rejected items |
|---|---:|---|
| 26 · Order exists | 19 | `14` has no order ID. `15` refers to order `1099`, which is missing. |
| 32 · Quantity is positive | 20 | `16` has quantity `0`. |

The cell displays the rejects. The quarantine table count is still **0**.

### Step 3 — Put the rules in a table

A row in the rules table tells the notebook **what to check** and **what reason to save** if a line fails. The first two cells set up the rule definitions and how to apply them. The last cell checks which order line versions will enter the load.

| Rule family | What you check |
|---|---|
| Completeness | The order ID and variant ID are present. |
| References | The order and variant exist in their source tables. |
| Allowed values | Quantity is above zero and unit price is zero or more. |

1. Save the six rules to `meta.dq_rule`. Each row defines one check. `param` holds the limit or the reference list the check uses.

**Cell 08 · Save the six data quality rules**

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

**Cell 09 · Define version and rule helpers**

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

**Cell 10 · Inspect latest versions**

```python
# Latest: the latest version of each item
items = latest_version(spark.table("dbo.bronze_order_item"), "order_item_id")
print("latest rows:", items.count(), "| soft deleted:", items.filter("is_deleted").count())
```

**Expected:** `latest rows: 18 | soft deleted: 1`. The three extra Bronze rows are older versions or exact repeats. They remain in Bronze.

### Step 4 — Run 1: build, check, and write

The first load turns the Bronze history into a current Silver table. It decides which item versions to check, whether the batch can proceed and where each item belongs.

#### 4a — Build the candidate items

A **candidate** is a current order line that is ready for quality checks. Start by deciding which Bronze version is current. Set deleted lines aside for the Silver delete operation.

Before adding payment and shipment status, choose **one payment and one shipment per order**. An order can have multiple payment attempts and shipment records. Selecting one of each keeps those records from multiplying its order lines when you join them.

1. Create the four tables used by the load. The **watermark** records the latest Bronze ingestion timestamp processed by a successful run. It starts at `1900-01-01`, so the first run reads every Bronze item row.

**Cell 11 · Create Silver and tracking tables**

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

**Cell 12 · Prepare reference, payment and shipment data**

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

**Cell 13 · Define the Silver line transformation**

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

| What you start with | What you do | What moves forward |
|---|---|---|
| 21 Bronze item rows | Keep the latest row for each order line ID. | 18 current lines |
| 18 current lines | Set aside the line marked deleted. | 17 lines for quality checks and 1 deletion for the Silver write |

**Cell 14 · Build**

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

#### 4b — Check the rules and apply the gate

The rule checks decide **which lines fail**. The quality gate makes a separate decision about the **whole batch**. It compares the share of failed lines with an allowed limit before result rows can be written.

An order line can fail twice, for example when its order ID is missing and the order lookup also fails. The gate counts that line once. The audit counts both rule failures.

1. Add a cell and run the code below. It defines `check_items`, which applies every active rule and returns the failures, one audit row for each rule, and the count checked. Each failure keeps the whole Bronze row as JSON in `raw_row`.

**Cell 15 · Define the rule runner**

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

2. Set `max_reject_pct = 10` in **Cell 01 · Parameters** and run it.
3. Add and run **Cell 16 · Check**. In this batch, **5 of the 17 lines checked fail**, so the reject rate is **29.4%**.

| Limit you set | Decision with a 29.4% reject rate |
|---|---|
| 10% | Stop the run before writing result rows. |
| 35% | Let the batch proceed. Save the passing lines and the rejected lines in their respective tables. |

**Cell 16 · Check**

```python
# Check: apply the rules, then run the gate
failures, audit_rows, checked = check_items(candidates, orders, variants, run_id)
rejected = failures.select("order_item_id").distinct().count()
pct = round(100 * rejected / checked, 1) if checked else 0.0
print(f"checked {checked} | rejected {rejected} ({pct}%) | rule failures {failures.count()}")
if pct > max_reject_pct:
    raise RuntimeError(f"Gate: {pct}% of the items failed a rule, more than the {max_reject_pct}% allowed. Nothing was written.")
```

**Expected stop:** `checked 17 | rejected 5 (29.4%) | rule failures 6`, followed by the gate error. Item `14` fails two rules. Silver, quarantine, and audit still have zero result rows. The watermark stays at `1900-01-01`.

4. In **Cell 01 · Parameters**, set `max_reject_pct = 35` and run the cell.
5. Rerun **Cell 16 · Check**. A passing gate takes you to the writes in Step 4c.

**Expected:** the same first line, and no error.

#### 4c — Write and inspect the results

Once the gate passes, write the data in this order.

```mermaid
flowchart LR
    G{"Quality gate"} -->|Pass| Q["Save quarantine and audit"]
    G -->|Fail| X["Stop before writing results"]
    Q --> S["Merge into Silver and apply deletes"]
    S --> W["Save the watermark"]
```

**Save the watermark last.** It tells the next run which Bronze rows have been handled. Saving it before the other writes could cause a rerun to skip rows that never reached their destination.

1. Add a cell and run the code below. It defines `write_rejects`. Quarantine uses `MERGE` on the item and the rule, so a rerun adds no rows. The audit replaces the rows of the same `run_id`.

**Cell 17 · Define quarantine and audit writes**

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

**Cell 18 · Define the Silver merge**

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

**Cell 19 · Write**

```python
# Write: save the rejects, merge the lines into Silver, then move the watermark
write_rejects(failures, audit_rows, run_id)
valid = candidates.join(failures.select("order_item_id").distinct(), "order_item_id", "left_anti")
merge_silver(build_lines(valid, payment, shipment, run_id), deleted)
(batch.agg(F.max("_ingest_ts").alias("last_ingest_ts")).filter("last_ingest_ts IS NOT NULL")
    .withColumn("run_id", F.lit(run_id)).write.format("delta").mode("append").saveAsTable("meta.silver_watermark"))
```

4. Read five rows from the saved Silver table. Check the item IDs, amounts, and payment and shipment statuses.

**Cell 20 · View saved Silver rows**

```python
display(spark.sql("""
    SELECT * FROM dbo.silver_order_line
    ORDER BY order_item_id
    LIMIT 5
"""))
```

**Expected:** items `1` through `5`. Item `2` has a unit price of `130.00` and a line amount of `260.00`.

5. Check the Silver row count, saved rejects, rule audit, and order `1004`.

**Cell 21 · Verify the first load**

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

| Order `1004` | Items | Payments used | Shipments used | Joined rows |
|---|---:|---:|---:|---:|
| Join the source rows directly | 2 | 2 | 2 | 8 |
| Reduce payment and shipment first | 2 | 1 | 1 | 2 |

`load_context` picks one payment and one shipment per order before the join.

### Step 5 — Run 2 and a rerun

A row can arrive today even though it describes an older change. Use the two timestamps to answer different questions.

| Question | Timestamp used |
|---|---|
| Should this run read the Bronze row? | Compare when it **arrived in Bronze** (`_ingest_ts`) with the saved watermark. |
| Can this row replace the Silver line? | Compare when it **changed in the source** (`updated_at`) with the version already saved in Silver. |

In this run you’ll read an older version of an existing line and a genuinely new line. Then you’ll run again with the same Bronze data.

1. Add a cell and run the code below. It adds the second load to Bronze: order 1012, its item 19, and the older version of item 2.

**Cell 22 · Add Run 2 data**

```python
# Run 2 data: new rows arrive in Bronze
spark.sql("INSERT INTO dbo.bronze_orders VALUES (1012, 80.00, TIMESTAMP'2026-12-10 07:50:00', false, TIMESTAMP'2026-12-10 08:00:00')")
spark.sql("INSERT INTO dbo.bronze_order_item VALUES (19, 1012, 2, 1, 80.00, TIMESTAMP'2026-12-10 07:51:00', false, TIMESTAMP'2026-12-10 08:00:00')")
spark.sql("INSERT INTO dbo.bronze_order_item VALUES (2, 1002, 2, 2, 125.00, TIMESTAMP'2026-12-09 09:01:00', false, TIMESTAMP'2026-12-10 08:00:00')")
print("bronze_order_item rows:", spark.table("dbo.bronze_order_item").count())
```

**Expected:** `bronze_order_item rows: 23`.

2. The **Run 2** row starts after you run **Cell 22 · Add Run 2 data** once. Use the **No-change rerun** row only after inspecting the Run 2 results.

   | Run | Set and run **Cell 01 · Parameters** | Run in order |
   |---|---|---|
   | Run 2 | `run_id = "run_002"`, `max_reject_pct = 35` | **14 · Build → 16 · Check → 19 · Write** |
   | No-change rerun | `run_id = "run_003"`, `max_reject_pct = 35` | **14 · Build → 16 · Check → 19 · Write → 23 · Verify runs** |

**Expected:** **Cell 14 · Build** prints `read 2 new Bronze rows | latest versions 2 | soft deleted 0`. **Cell 16 · Check** prints `checked 2 | rejected 0 (0.0%) | rule failures 0`.

3. Add and run **Cell 23 · Verify runs** to inspect items `2` and `19` in Silver.

**Cell 23 · Verify runs**

```python
# Runs: Silver by run, and items 2 and 19
spark.sql("SELECT pipeline_run_id, COUNT(*) AS lines FROM dbo.silver_order_line GROUP BY 1 ORDER BY 1").show()
spark.sql("SELECT order_item_id, unit_price, line_amount, pipeline_run_id FROM dbo.silver_order_line WHERE order_item_id IN (2, 19) ORDER BY 1").show()
```

| Item | What arrived | What you see in Silver |
|---|---|---|
| `2` | An older version with unit price `125.00` | The newer version from `run_001` keeps unit price `130.00` and line amount `260.00`. |
| `19` | A new item | `run_002` adds a line amount of `80.00`. |

**Expected by run:** `run_001` has 12 lines and `run_002` has 1.

4. Follow the **No-change rerun** row. Leave Bronze as it is and start at **Cell 01 · Parameters**.

**Expected:** **Cell 14 · Build** reads `0` new Bronze rows. **Cell 23 · Verify runs** still shows 12 lines for `run_001` and 1 for `run_002`.

### Step 6 — Late data and replay

In quarantine you saw **R27 on order item `18`**. The line refers to **variant `99`**, which was missing from the product variant table. Adding the variant fixes that reference, but the original order item has no new arrival for the watermark to pick up.

| Path | What it reads |
|---|---|
| Regular incremental load | Bronze order-item rows that arrived after the watermark |
| Replay | Open quarantine records, checked against the current reference tables |

```mermaid
flowchart LR
    Q["Open quarantine"] --> C{"Passes checks now?"}
    C -->|Yes| S["Write to Silver"]
    S --> R["Mark quarantine row resolved"]
    C -->|No| K["Keep in quarantine"]
```

You’ll add the late variant, check the usual incremental input, and then replay the saved order line.

1. Insert the late variant `99` into Bronze.

**Cell 24 · Add the late variant**

```python
# Late data: variant 99 arrives in Bronze
spark.sql("INSERT INTO dbo.bronze_product_variant VALUES (99, TIMESTAMP'2026-12-10 09:00:00', false, TIMESTAMP'2026-12-10 09:05:00')")
```

2. Set `run_id = "run_004"` in **Cell 01 · Parameters** and run it.
3. Run **Cell 14 · Build** to check whether the ordinary incremental load sees item `18` again.

**Expected:** `read 0 new Bronze rows`. A normal run doesn't see item 18 again. It stays in quarantine.

4. Add a cell and run the code below. It is the first half of the replay. It takes the open quarantine rows, rebuilds each item from its `raw_row`, and applies the same rules against today's reference data.

**Cell 25 · Check open quarantine**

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

**Cell 26 · Write replay results**

```python
# Replay: move the items that passed into Silver
write_rejects(failures, audit_rows, run_id)
merge_silver(build_lines(passed, payment, shipment, run_id))
ids = ",".join(str(r[0]) for r in passed.select("order_item_id").collect()) or "NULL"
spark.sql(f"UPDATE quarantine.order_item SET resolved_at = current_timestamp(), resolved_run_id = '{run_id}' WHERE resolved_at IS NULL AND order_item_id IN ({ids})")
print("silver_rows:", spark.table("dbo.silver_order_line").count(), "| open in quarantine:", spark.table("quarantine.order_item").filter("resolved_at IS NULL").count())
```

**Expected:** `silver_rows: 14 | open in quarantine: 5`. The five open rule-failure rows belong to **four items**, `14` through `17`.

Inspect item `18` in both saved tables.

**Cell 27 · Verify item 18 after replay**

```python
display(spark.sql("""
    SELECT order_item_id, variant_id, line_amount, pipeline_run_id
    FROM dbo.silver_order_line WHERE order_item_id = 18
"""))
display(spark.sql("""
    SELECT order_item_id, dq_rule, resolved_at, resolved_run_id
    FROM quarantine.order_item WHERE order_item_id = 18
"""))
```

| Before replay | After replay |
|---|---|
| Item `18` failed R27 because variant `99` was missing. | Silver has item `18` with variant `99` and line amount `20.00`. Its R27 quarantine row is resolved by `run_004`. |

6. Set `run_id = "run_005"` in **Cell 01 · Parameters** and run it. Then rerun **Cell 25 · Check open quarantine** → **Cell 26 · Write replay results**.

**Expected:** `held 4 | still failing 4 | passed 0`, then `silver_rows: 14 | open in quarantine: 5`. Silver and open quarantine counts stay the same. The audit records the new replay run.

### Step 7 — Reconcile the layers

Check that the latest Bronze order lines are accounted for in three groups. Count **distinct order line IDs** in quarantine because the same line can have multiple rule failures.

| Group | What it means |
|---|---|
| Deleted | The latest Bronze version says the line was deleted. |
| Open quarantine | The latest line still has an unresolved failure. |
| Silver | The line passed the checks, including any replay that resolved its failure. |

After this check, compare order totals with the Silver line amounts. A mismatch is an investigation warning. Both orders stay available in Silver.

1. Add a cell and run the code below. It starts from the 19 items that Bronze holds, and subtracts the ones that left the flow on purpose.

**Cell 28 · Reconcile Bronze, quarantine and Silver**

```python
# Reconcile: Bronze items = soft deleted + open in quarantine + Silver
latest = latest_version(spark.table("dbo.bronze_order_item"), "order_item_id")
n_keys, n_gone = latest.count(), latest.filter("is_deleted").count()
n_open = spark.table("quarantine.order_item").filter("resolved_at IS NULL").select("order_item_id").distinct().count()
n_silver = spark.table("dbo.silver_order_line").count()
print(f"latest items in Bronze {n_keys} | soft deleted {n_gone} | open in quarantine {n_open} | in Silver {n_silver} | difference {n_keys - n_gone - n_open - n_silver}")
```

**Expected:** **19 latest Bronze items = 1 soft-deleted item + 4 open quarantine items + 14 Silver items**. The difference is `0`.

2. Add a cell and run the code below. It is Rule 36, a **warning**, not a failure. It lists the orders whose Silver lines don't add up to the order total.

**Cell 29 · Check the order-total warning**

```python
# Rule 36 (warning): orders whose lines do not add up to the order total
orders = latest_version(spark.table("dbo.bronze_orders"), "order_id").filter("NOT is_deleted")
sums = spark.table("dbo.silver_order_line").groupBy("order_id").agg(F.sum("line_amount").alias("lines_total"))
(orders.join(sums, "order_id", "left").withColumn("lines_total", F.coalesce("lines_total", F.lit(0).cast("decimal(14,2)")))
    .filter(F.abs(F.col("total_amount") - F.col("lines_total")) > 0.01)
    .select("order_id", "total_amount", "lines_total").show())
```

**Expected:** two orders. Order 1002 has total 250.00 and lines 260.00 (the corrected price). Order 1008 has total 70.00 and lines 0.00 (its only item was soft deleted). Both stay in Silver. A person decides what each one means.

### Step 8 — Repeat two checks in Dataflow Gen2

Use **Dataflow Gen2** to remove exact duplicates and keep rows with positive quantity. Compare the saved output with the notebook’s version-aware Silver table.

1. In your workspace, select **+ New item**, then search for and select **Dataflow Gen2**.
2. In **Name**, enter `df_s20_order_item`. Leave every other setting as it is. Select **Create**.
3. Select **Get data**, then **More...**. Search for **Lakehouse** and select it. Select your Lakehouse `lh_ecomsphere_s20`, check the table `bronze_order_item` under `dbo`, and select **Create**.
4. Select the first column header, hold **Shift**, and select the last. Right-click a selected header and select **Remove duplicates**.
5. On the `quantity` header, open the filter arrow. Select **Number filters**, then **Greater than...**, enter `0`, and select **OK**.
6. In the **Query settings** pane on the right, scroll to the bottom and select **Choose data destination**. Select **Lakehouse**, then **Next**. Choose `lh_ecomsphere_s20` and the new table name `silver_order_line_dataflow`. Select **Next**, choose the update method **Replace**, and select **Save settings**.
7. Select **Publish** in the lower-right corner. Wait until the spinner beside the dataflow stops.
8. Back in the notebook, inspect the saved Dataflow table, then count its rows and distinct items.

**Cell 30 · View saved Dataflow rows**

```python
display(spark.sql("""
    SELECT * FROM dbo.silver_order_line_dataflow
    ORDER BY order_item_id, updated_at
    LIMIT 5
"""))
```

**Cell 31 · Check Dataflow row counts**

```python
# Dataflow: what did the dataflow write?
df = spark.table("dbo.silver_order_line_dataflow")
print(df.count(), "rows,", df.select("order_item_id").distinct().count(), "distinct order_item_id")
```

**Expected:** `21 rows, 18 distinct order_item_id`. The dataflow removed the one exact repeat (item 5) and the zero-quantity row (item 16). It still holds several versions of items 2 and 9, keeps the soft-deleted version, and gives no reason for what it removed.

| | Notebook exercise | Dataflow exercise |
|---|---|---|
| Rows retained | Latest valid version of each item | Every row passing the two query steps |
| Rules and rejects | `meta.dq_rule` and saved quarantine reasons | Remove Duplicates and Quantity filter steps |
| Write behavior | Incremental `MERGE` with a watermark | Replace the destination table |

<details>
<summary><strong>Reset the exercise</strong></summary>

1. In **Cell 01 · Parameters**, set `run_id = "run_001"` and `max_reject_pct = 35`. Run Cell 01, then Cells **02–06** in order. **Cell 04 · Seed** drops and recreates the exercise tables. Use it only in this session’s Lakehouse.
2. Continue at Step 2 with **Cell 07 · Run two rules directly**.
3. To repeat Step 8 from a blank dataflow, delete `df_s20_order_item` and its output table `dbo.silver_order_line_dataflow` before recreating them.

</details>

## Check your understanding

1. Item 18 failed Rule 27 in run 1. Why did run 2 not look at it again, and what did the replay read instead?
2. Order 1004 has 2 items, 2 payments, and 2 shipments. Which step keeps it at 2 lines, and what stops the run if that fails?
3. The gate was set to 10 and the run stopped. What was written?

<details>
<summary><strong>Lakehouse tables</strong></summary>

| Table | What it holds |
|---|---|
| Five `dbo.bronze_*` tables | Orders, order items, product variants, payments, and shipments |
| `meta.dq_rule` | One row per check |
| `dbo.silver_order_line` | One line per accepted order item |
| `quarantine.order_item` | One row per item and failed rule, with its reason and resolution status |
| `dbo.silver_data_quality_audit` | One row per rule and run |
| `meta.silver_watermark` | The history of processed Bronze ingestion timestamps |
| `dbo.silver_order_line_dataflow` | The result of the two Dataflow Gen2 checks |

</details>

## FAQ

<details>
<summary><b>Why is an older version of an item not quarantined?</b></summary>

Bronze keeps older versions as source history. The load picks the latest item version before it applies the quality rules. Quarantine holds the candidate rows that fail those checks.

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
