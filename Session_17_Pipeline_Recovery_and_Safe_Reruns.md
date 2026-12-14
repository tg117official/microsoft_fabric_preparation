# Session 17 — Pipeline Recovery and Safe Reruns

**60 minutes · Azure Database for MySQL · Fabric pipeline · Lakehouse · Notebook · SQL analytics endpoint**

## Today at a glance

**The problem**

- Your Session 16 pipeline loads every table in a loop. When one table fails, the run stops before anything is recorded.
- Nothing says which table failed. The tables that did load are not audited, and their watermarks stay where they were.

**What you build**

- The pipeline again, in a faster form (Steps 2–8), with five tables instead of twelve.
- A version that records each failed table with its error, moves the watermarks of the tables that loaded, and still ends the run as **Failed**.
- A rerun you can trust: Bronze repeats rows but never gains or loses a version.

**What you will see**

| Run | What happens | Result |
|---|---|---|
| Run 1 | A column was renamed in `shipment`. | 4 tables load 33 rows. `shipment` fails. The run fails. The audit is empty. |
| Run 2 | Same failure, now caught. | Audit: 4 tables `SUCCEEDED` (33 loaded, 0 new), `shipment` `FAILED` with its error. The run still fails. |
| Run 3 | The owner renames the column back. | `shipment` loads 8 rows, 8 of them new. The run succeeds. |

**Three approaches, one after the other**

| Approach | What it does | What it still can't do |
|---|---|---|
| **1. Stop at the first failure.** Steps 2–9. | The Session 16 design. The finish notebook runs only if the loop succeeds. | Record what happened. A failed run leaves rows in Bronze and no audit and no watermark. |
| **2. Catch each failure.** Steps 10–13. | A failed copy logs `FAILED` and its error. The other tables are audited and their watermarks move. | Tell a glitch that passes in a minute from a fault that doesn't. |
| **3. Retry, fix, and rerun.** Steps 12 and 14–15. | A retry absorbs short glitches. After the fix, a plain rerun picks up the failed table. | Nothing today. Step 15 proves the rerun added no new versions. |

| Time | What you do | Section |
|---|---|---|
| 0–4 min | Read the plan and the words you will see | [What you will build](#what-you-will-build) |
| 4–10 min | Seed the five source tables and create the control tables | [Steps 1–2](#step-1--seed-the-five-source-tables) |
| 10–15 min | Create the plan and finish notebooks | [Steps 3–4](#step-3--create-the-plan-notebook) |
| 15–27 min | Build the pipeline | [Steps 5–8](#step-5--create-the-pipeline-and-the-loop) |
| 27–33 min | Run 1: one table fails | [Step 9](#step-9--run-1-a-renamed-column-breaks-one-table) |
| 33–44 min | Catch the failure | [Steps 10–12](#step-10--create-the-failure-notebook) |
| 44–50 min | Run 2: the failure is recorded | [Step 13](#step-13--run-2-the-same-failure-now-recorded) |
| 50–60 min | Fix the source, run again, and prove the rerun was safe | [Steps 14–15](#step-14--fix-the-source-and-run-again) |

## What you will build

| Object | What it is | Why it exists |
|---|---|---|
| `lh_ecomsphere_s17` | A Lakehouse | One place that the notebooks and the pipeline read and write |
| `meta.pipeline_config` | The **control table**. One row per source table. | The one place you edit to change what loads |
| `meta.cdc_watermark` | The **watermark table** | Remembers how far each table has loaded |
| `meta.run_plan` | The **run plan**: the tables to load in this run | A pipeline can read a list but can't join two tables, so a notebook joins them |
| `governance.pipeline_run_audit` | The **audit table** | One row per table per run, with its status and, for a failure, the error |
| `nb_s17_setup`, `nb_s17_plan`, `nb_s17_finish`, `nb_s17_log_failure` | Four notebooks | Create the control tables, build the run plan, move the watermarks and write the audit, and record a failure |
| `pl_s17_ingest_mysql` | The pipeline | Builds the run plan, copies each table, then runs the finish notebook |
| `dbo.bronze_*` | One Bronze table per source table | Keeps every row version exactly as it arrived |

| Term | What it means |
|---|---|
| **Control table** | A list that tells the pipeline what to do. |
| **CDC** (change data capture) | Finding and loading only what changed. Names that start with `cdc_` belong to it. |
| **Watermark** | The `updated_at` time up to which a table is already loaded. A table that was never loaded starts at `1900-01-01`, which means "load everything". |
| **Overlap** | Each run reads a few minutes again, in case a row was committed late. The repeats are expected. |
| **Window** | The range of `updated_at` values one run reads. The **window start** is the watermark minus the overlap. In the code it is `lower_bound`, or `window_start` in the audit. The **window end** is the newest `updated_at` in the table when the pass starts. In the code it is `cdc_window_end`, or `window_end` in the audit. |
| **`record_hash`** | A fingerprint of a row's values. If any value changes, the fingerprint changes. |
| **New version** | A Bronze row whose `record_hash` Bronze has never received before. A repeat is not a new version. |
| **Lookup**, **ForEach**, **Copy activity** | Pipeline activities. A Lookup reads rows and hands them on. A ForEach repeats the activities inside it once per item. A Copy activity reads rows from a source and writes them to a destination. |
| **On success**, **On fail**, **On completion** | The three ways to join one activity to the next. The next activity runs after a success, after a failure, or after either. |
| **Retry** | Running a failed activity again, automatically, before calling it failed. |
| **Safe rerun** | Running the pipeline again after a failure, with no row lost and no version invented. |
| **Schema drift** | The source changes shape, for example a column is renamed, and nobody tells the pipeline. |

```mermaid
flowchart LR
    A["run_plan"] --> B["lkp_plan"] --> C["foreach_table"]
    subgraph loop["inside foreach_table, once per table"]
        D["lkp_upper_bound"] --> E["copy_table"]
        E -->|On fail| F["log_failure"]
    end
    C -->|On completion| G["run_finish"]
```

<details>
<summary><b>If you took Session 16: what changed</b></summary>

- All objects are new and end in `_s17`. Nothing from Session 16 is needed.
- Five tables load instead of twelve: `customer`, `product`, `orders`, `payment`, and `shipment`. The pipeline is the same design, so you build it fast.
- The audit table has an `error_message` column from the start. It stays empty until Step 10.
- The finish notebook now handles failed tables and ends the run as **Failed** when one table failed.
- There is no switch-on step. All five tables are active from the start.

</details>

## What you need

| Item | Value in this lesson | Where you get it |
|---|---|---|
| Fabric workspace | A workspace on an active Trial or paid capacity | Your own workspace, or the class workspace |
| MySQL server | The full host name, such as `<server-name>.mysql.database.azure.com` | The database owner |
| Copy login | `fabric_reader_s13` and its password, with `SELECT` on every table in `ecomsphere` | The database owner. Step 1 creates it on a new server and widens the grant on an existing one. |
| MySQL connection in Fabric | An **Azure Database for MySQL** connection that uses the copy login | Step 6 selects it, or creates it if you don't have one |

| Role | What they do today |
|---|---|
| **Database owner** | Creates the five tables, then renames one column to break `shipment`, then renames it back |
| **Copy login** | Reads the tables for Fabric. It can't change data. |

---

## Exercise

### Step 1 — Seed the five source tables

**Who:** the database owner, once for the whole class. Learners go to [Step 2](#step-2--create-the-lakehouse-and-the-control-tables).  
**Starting state:** an empty `ecomsphere` database, or one from an earlier session. The script replaces the five tables it uses.  
**Why:** the pipeline needs source tables to load. Each has `updated_at`, which MySQL sets on every change, and `is_deleted`, a flag that starts as false.

1. Sign in to the server as the admin user.
2. Open the script below and run it. It creates five tables and fills them with 41 rows.

<details>
<summary><b>Seed script: 5 tables, 41 rows</b></summary>

```sql
CREATE DATABASE IF NOT EXISTS ecomsphere;
USE ecomsphere;

DROP TABLE IF EXISTS customer, product, orders, payment, shipment;

CREATE TABLE customer (
    customer_id INT NOT NULL PRIMARY KEY,
    full_name VARCHAR(80) NOT NULL,
    email VARCHAR(80) NOT NULL,
    city VARCHAR(50) NOT NULL,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE product (
    product_id INT NOT NULL PRIMARY KEY,
    product_name VARCHAR(80) NOT NULL,
    brand_id INT NOT NULL,
    category_id INT NOT NULL,
    list_price DECIMAL(12,2) NOT NULL,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE orders (
    order_id INT NOT NULL PRIMARY KEY,
    customer_id INT NOT NULL,
    order_status VARCHAR(20) NOT NULL,
    total_amount DECIMAL(12,2) NOT NULL,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE payment (
    payment_id INT NOT NULL PRIMARY KEY,
    order_id INT NOT NULL,
    payment_method VARCHAR(20) NOT NULL,
    amount DECIMAL(12,2) NOT NULL,
    payment_status VARCHAR(20) NOT NULL,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE shipment (
    shipment_id INT NOT NULL PRIMARY KEY,
    order_id INT NOT NULL,
    warehouse_id INT NOT NULL,
    shipment_status VARCHAR(20) NOT NULL,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE
);

INSERT INTO customer (customer_id, full_name, email, city, updated_at) VALUES
    (201, 'Asha Rao',     'asha.rao@example.com',     'Pune',      '2026-12-09 09:00:00'),
    (202, 'Ravi Menon',   'ravi.menon@example.com',   'Kochi',     '2026-12-09 09:01:00'),
    (203, 'Neha Kapoor',  'neha.kapoor@example.com',  'Delhi',     '2026-12-09 09:02:00'),
    (204, 'Imran Shaikh', 'imran.shaikh@example.com', 'Mumbai',    '2026-12-09 09:03:00'),
    (205, 'Divya Nair',   'divya.nair@example.com',   'Chennai',   '2026-12-09 09:04:00'),
    (206, 'Karan Mehta',  'karan.mehta@example.com',  'Ahmedabad', '2026-12-09 09:05:00'),
    (207, 'Sana Iyer',    'sana.iyer@example.com',    'Bengaluru', '2026-12-09 09:06:00'),
    (208, 'Vikram Das',   'vikram.das@example.com',   'Kolkata',   '2026-12-09 09:07:00');

INSERT INTO product (product_id, product_name, brand_id, category_id, list_price, updated_at) VALUES
    (101, 'Trail Runner Shoe', 1, 10, 120.00, '2026-12-09 09:00:00'),
    (102, 'City Sneaker',      2, 10,  99.50, '2026-12-09 09:01:00'),
    (103, 'Rain Jacket',       1, 20, 175.00, '2026-12-09 09:02:00'),
    (104, 'Daypack 20L',       3, 30,  70.00, '2026-12-09 09:03:00'),
    (105, 'Wool Cap',          2, 30,  35.00, '2026-12-09 09:04:00');

INSERT INTO orders (order_id, customer_id, order_status, total_amount, updated_at) VALUES
    (1001, 201, 'PLACED',    120.00, '2026-12-09 09:00:00'),
    (1002, 202, 'PAID',      250.00, '2026-12-09 09:01:00'),
    (1003, 203, 'PAID',      450.00, '2026-12-09 09:02:00'),
    (1004, 201, 'SHIPPED',   325.00, '2026-12-09 09:03:00'),
    (1005, 204, 'PAID',       99.50, '2026-12-09 09:04:00'),
    (1006, 205, 'PLACED',    175.00, '2026-12-09 09:05:00'),
    (1007, 206, 'DELIVERED', 860.00, '2026-12-09 09:06:00'),
    (1008, 202, 'PAID',       70.00, '2026-12-09 09:07:00'),
    (1009, 207, 'PLACED',    640.00, '2026-12-09 09:08:00'),
    (1010, 208, 'SHIPPED',   199.99, '2026-12-09 09:09:00');

INSERT INTO payment (payment_id, order_id, payment_method, amount, payment_status, updated_at) VALUES
    (1,  1001, 'CARD',       120.00, 'PENDING',  '2026-12-09 09:00:00'),
    (2,  1002, 'UPI',        250.00, 'CAPTURED', '2026-12-09 09:01:00'),
    (3,  1003, 'CARD',       450.00, 'CAPTURED', '2026-12-09 09:02:00'),
    (4,  1004, 'NETBANKING', 325.00, 'CAPTURED', '2026-12-09 09:03:00'),
    (5,  1005, 'UPI',         99.50, 'CAPTURED', '2026-12-09 09:04:00'),
    (6,  1006, 'CARD',       175.00, 'PENDING',  '2026-12-09 09:05:00'),
    (7,  1007, 'CARD',       860.00, 'CAPTURED', '2026-12-09 09:06:00'),
    (8,  1008, 'UPI',         70.00, 'CAPTURED', '2026-12-09 09:07:00'),
    (9,  1009, 'CARD',       640.00, 'PENDING',  '2026-12-09 09:08:00'),
    (10, 1010, 'UPI',        199.99, 'CAPTURED', '2026-12-09 09:09:00');

INSERT INTO shipment (shipment_id, order_id, warehouse_id, shipment_status, updated_at) VALUES
    (1, 1003, 2, 'PACKED',    '2026-12-09 09:00:00'),
    (2, 1004, 1, 'SHIPPED',   '2026-12-09 09:01:00'),
    (3, 1005, 1, 'PACKED',    '2026-12-09 09:02:00'),
    (4, 1007, 2, 'DELIVERED', '2026-12-09 09:03:00'),
    (5, 1008, 2, 'PACKED',    '2026-12-09 09:04:00'),
    (6, 1010, 1, 'SHIPPED',   '2026-12-09 09:05:00'),
    (7, 1002, 1, 'SHIPPED',   '2026-12-09 09:06:00'),
    (8, 1006, 2, 'PACKED',    '2026-12-09 09:07:00');

SELECT 'customer' AS source_table, COUNT(*) AS source_rows FROM customer
UNION ALL SELECT 'product', COUNT(*) FROM product
UNION ALL SELECT 'orders', COUNT(*) FROM orders
UNION ALL SELECT 'payment', COUNT(*) FROM payment
UNION ALL SELECT 'shipment', COUNT(*) FROM shipment;
```

</details>

**Expected:** the last query in the script returns 5 rows. The `source_rows` values are:

| `source_table` | `source_rows` |
|---|---:|
| `customer` | 8 |
| `product` | 5 |
| `orders` | 10 |
| `payment` | 10 |
| `shipment` | 8 |

3. Run this script. It creates the copy login if it doesn't exist and lets it read every table in `ecomsphere`.  
   *The login can only read, so Fabric can never change the source. It keeps the name from Session 13, so an existing server needs no new login.*

```sql
CREATE USER IF NOT EXISTS 'fabric_reader_s13'@'%' IDENTIFIED BY RANDOM PASSWORD REQUIRE SSL;
GRANT SELECT ON ecomsphere.* TO 'fabric_reader_s13'@'%';
SHOW GRANTS FOR 'fabric_reader_s13'@'%';
```

**Expected:** `SHOW GRANTS` lists `GRANT SELECT ON ecomsphere.*` for `fabric_reader_s13`.

> [!NOTE]
> **Existing server:** the login already exists, so MySQL shows no password. Use the password you already have.
>
> **New server:** the first statement shows a generated password once.

4. **New server only.** Copy the generated password from the result of item 3. Send it to each learner privately.

### Step 2 — Create the Lakehouse and the control tables

**Who:** you.  
**Starting state:** an empty workspace for today. The control tables don't exist yet.  
**Why:** every notebook and pipeline today works from this Lakehouse. The control table says what to load. The watermark table says how far each table has got. The audit table records what each run did.

1. In your workspace, select **+ New item → Lakehouse**. Name it `lh_ecomsphere_s17`. Leave **Lakehouse schemas** selected. Select **Create**.  
   *Schemas let you group tables as `meta`, `dbo`, and `governance`.*
2. In the Lakehouse ribbon, select **Open notebook → New notebook**. Rename the notebook `nb_s17_setup`.  
   *This notebook creates the control tables. You use it again to start over.*
3. Paste the code below into the first cell and run it. It creates the `meta` schema and an empty control table, `meta.pipeline_config`.

```python
spark.conf.set("spark.sql.session.timeZone", "UTC")

spark.sql("CREATE SCHEMA IF NOT EXISTS meta")

spark.sql("DROP TABLE IF EXISTS meta.pipeline_config")
spark.sql("""
CREATE TABLE meta.pipeline_config (
    source_table    STRING,
    bronze_table    STRING,
    hash_columns    STRING,
    overlap_minutes INT,
    is_active       INT
) USING DELTA
""")
```

4. Add a second cell. Paste the code below and run it. It fills the control table with one row per source table. All five tables are switched on.

```python
spark.sql("""
INSERT INTO meta.pipeline_config VALUES
    ('ecomsphere.customer', 'bronze_customer', 'customer_id,full_name,email,city,updated_at,is_deleted',               0, 1),
    ('ecomsphere.product',  'bronze_product',  'product_id,product_name,brand_id,category_id,list_price,updated_at,is_deleted', 0, 1),
    ('ecomsphere.orders',   'bronze_orders',   'order_id,customer_id,order_status,total_amount,updated_at,is_deleted', 5, 1),
    ('ecomsphere.payment',  'bronze_payment',  'payment_id,order_id,payment_method,amount,payment_status,updated_at,is_deleted', 5, 1),
    ('ecomsphere.shipment', 'bronze_shipment', 'shipment_id,order_id,warehouse_id,shipment_status,updated_at,is_deleted', 5, 1)
""")
```

5. Add a third cell. Paste the code below and run it. It creates the empty watermark table and the empty audit table, then lists the control table so you can check it.

```python
spark.sql("DROP TABLE IF EXISTS meta.cdc_watermark")
spark.sql("""
CREATE TABLE meta.cdc_watermark (
    source_system                 STRING,
    source_object                 STRING,
    watermark_column              STRING,
    last_successful_watermark_utc TIMESTAMP,
    last_successful_run_id        STRING,
    last_successful_run_utc       TIMESTAMP,
    status                        STRING
) USING DELTA
""")

spark.sql("CREATE SCHEMA IF NOT EXISTS governance")
spark.sql("DROP TABLE IF EXISTS governance.pipeline_run_audit")
spark.sql("""
CREATE TABLE governance.pipeline_run_audit (
    run_id        STRING,
    source_table  STRING,
    bronze_table  STRING,
    window_start  STRING,
    window_end    STRING,
    rows_loaded   BIGINT,
    new_versions  BIGINT,
    status        STRING,
    error_message STRING,
    audited_at    TIMESTAMP
) USING DELTA
""")

display(spark.sql("""
SELECT source_table, bronze_table, overlap_minutes, is_active
FROM meta.pipeline_config
ORDER BY source_table
"""))
```

**Expected:** 5 rows, one for each source table. `is_active` is 1 on every row. `overlap_minutes` is 5 for `ecomsphere.orders`, `ecomsphere.payment`, and `ecomsphere.shipment`, and 0 for `ecomsphere.customer` and `ecomsphere.product`.

<details>
<summary><b>What each column of <code>meta.pipeline_config</code> does</b></summary>

| Column | What it holds | Used by |
|---|---|---|
| `source_table` | The MySQL table, with its database | The plan notebook, the Lookup that finds the window end, and the copy query |
| `bronze_table` | The Bronze table the rows go into | The copy destination |
| `hash_columns` | The columns that go into `record_hash`, as a comma-separated list | The copy query. Every table has different columns, so the list is data. |
| `overlap_minutes` | How many minutes each run reads again | The plan notebook. Tables that record events get 5 minutes, because a late commit can happen. Reference tables get 0. |
| `is_active` | 1 loads the table. 0 skips it. | The plan notebook |

Cells 1 to 3 drop and create the tables, so running them again starts over.

</details>

### Step 3 — Create the plan notebook

**Who:** you.  
**Starting state:** `meta.pipeline_config` has 5 rows. `meta.cdc_watermark` is empty.  
**Why:** the pipeline can read a table but can't join two. This notebook joins the control table and the watermark table into one run plan for the pipeline to read.

1. In the `lh_ecomsphere_s17` ribbon, select **Open notebook → New notebook**. Name it `nb_s17_plan`.
2. Paste this into the first cell:

```python
run_id = "manual"
```

3. On that cell's toolbar, select **...** (More commands) → **Toggle parameter cell**. The cell is now marked **Parameters**.  
   *The pipeline replaces `run_id` with its own run ID. That ties the run plan to one run.*
4. Add a second cell. Paste this code. It adds a watermark row for any active table that has none, then builds the run plan with the start of each table's window.

```python
spark.conf.set("spark.sql.session.timeZone", "UTC")

spark.sql("""
INSERT INTO meta.cdc_watermark
SELECT 'mysql_ecomsphere', c.source_table, 'updated_at',
       TIMESTAMP '1900-01-01 00:00:00', NULL, NULL, 'READY'
FROM meta.pipeline_config c
LEFT ANTI JOIN meta.cdc_watermark w ON w.source_object = c.source_table
WHERE c.is_active = 1
""")

spark.sql(f"""
CREATE OR REPLACE TABLE meta.run_plan USING DELTA AS
SELECT '{run_id}' AS run_id,
       c.source_table,
       c.bronze_table,
       c.hash_columns,
       date_format(greatest(timestampadd(MINUTE, -c.overlap_minutes, w.last_successful_watermark_utc),
                            TIMESTAMP '1900-01-01 00:00:00'),
                   'yyyy-MM-dd HH:mm:ss') AS lower_bound
FROM meta.pipeline_config c
JOIN meta.cdc_watermark w ON w.source_object = c.source_table
WHERE c.is_active = 1
""")

display(spark.sql("""
SELECT run_id, source_table, bronze_table, lower_bound
FROM meta.run_plan
ORDER BY source_table
"""))
```

5. Select **Run all**.

**Expected:** 5 rows: `ecomsphere.customer`, `ecomsphere.orders`, `ecomsphere.payment`, `ecomsphere.product`, and `ecomsphere.shipment`. `run_id` is `manual` and `lower_bound` (the window start) is `1900-01-01 00:00:00` on every row.

> [!NOTE]
> Running the notebook by hand is safe. It only rebuilds the run plan. Keep this run: Step 5 picks the table `meta.run_plan` in a Lookup.

<details>
<summary><b>What the plan notebook does</b></summary>

- The first statement adds a watermark row, dated `1900-01-01`, for every active table that has none.
- The second statement builds `meta.run_plan`. It joins each active control row to its watermark row. The window start is the watermark minus the table's overlap. It never goes earlier than `1900-01-01 00:00:00`.
- `CREATE OR REPLACE` rebuilds the table on every run, so it always holds only the current run's plan.

</details>

### Step 4 — Create the finish notebook

**Who:** you.  
**Starting state:** `nb_s17_plan` exists. No pipeline exists yet. `governance.pipeline_run_audit` is empty.  
**Why:** the watermarks must move forward only after the copies are done. This notebook moves them and writes one audit row per table. It assumes every table succeeded. You change that in Step 11.

> [!WARNING]
> Never run this notebook by hand. The Bronze tables don't exist yet. The pipeline runs it.

1. In the `lh_ecomsphere_s17` ribbon, select **Open notebook → New notebook**. Name it `nb_s17_finish`.
2. Paste this into the first cell:

```python
run_id = "manual"
```

3. On that cell's toolbar, select **...** (More commands) → **Toggle parameter cell**.  
   *The pipeline passes its run ID into this cell.*
4. Add a second cell. Paste this code. For each table in the run plan, it finds the newest `cdc_window_end` and saves it as that table's watermark.

```python
spark.conf.set("spark.sql.session.timeZone", "UTC")

plan = spark.sql(f"""
SELECT source_table, bronze_table
FROM meta.run_plan
WHERE run_id = '{run_id}'
""").collect()

for row in plan:
    newest = spark.sql(f"""
    SELECT date_format(MAX(to_timestamp(cdc_window_end)), 'yyyy-MM-dd HH:mm:ss')
    FROM dbo.{row.bronze_table}
    WHERE pipeline_run_id = '{run_id}'
    """).first()[0]

    new_watermark = f"TIMESTAMP '{newest}'" if newest else "last_successful_watermark_utc"

    spark.sql(f"""
    UPDATE meta.cdc_watermark
    SET last_successful_watermark_utc = {new_watermark},
        last_successful_run_id        = '{run_id}',
        last_successful_run_utc       = current_timestamp(),
        status                        = 'SUCCEEDED'
    WHERE source_object = '{row.source_table}'
    """)

display(spark.sql("""
SELECT source_object, last_successful_watermark_utc, status
FROM meta.cdc_watermark
ORDER BY source_object
"""))
```

5. Add a third cell. Paste this code. For each table in the run plan, it counts the rows loaded and the new versions, and appends one audit row.

```python
from pyspark.sql import functions as F

plan = spark.sql(f"""
SELECT source_table, bronze_table, lower_bound
FROM meta.run_plan
WHERE run_id = '{run_id}'
""").collect()

audit_rows = []
for row in plan:
    bronze = spark.table(f"dbo.{row.bronze_table}")
    this_run = bronze.filter(f"pipeline_run_id = '{run_id}'")
    earlier = bronze.filter(f"pipeline_run_id <> '{run_id}'")

    new_versions = (this_run.select("record_hash").distinct()
                    .join(earlier.select("record_hash").distinct(), "record_hash", "left_anti")
                    .count())
    window_end = this_run.agg(F.max("cdc_window_end")).first()[0]

    audit_rows.append((run_id, row.source_table, row.bronze_table, row.lower_bound,
                       window_end, this_run.count(), new_versions, "SUCCEEDED", None))

audit = (spark.createDataFrame(
            audit_rows,
            "run_id string, source_table string, bronze_table string, window_start string, "
            "window_end string, rows_loaded long, new_versions long, status string, error_message string")
         .withColumn("audited_at", F.current_timestamp()))
audit.write.format("delta").mode("append").saveAsTable("governance.pipeline_run_audit")
```

6. Select **Save**.

<details>
<summary><b>Where the new watermark comes from, and what one audit row means</b></summary>

In Step 7 you add a column named `cdc_window_end` to every Bronze row. It holds the window end that the copy used for that table, as text. The second cell takes the newest `cdc_window_end` among this run's rows and stores it as the watermark. A table with no rows in this run keeps its old watermark. The pipeline can't pass a value out of a ForEach loop, so the rows carry it instead.

| Audit column | Meaning |
|---|---|
| `window_start`, `window_end` | The window the copy used. `window_end` is empty when the run loaded no rows. |
| `rows_loaded` | Rows this run appended to the Bronze table, including repeats from the overlap |
| `new_versions` | Distinct `record_hash` values in this run that Bronze had never received before |
| `status` | `SUCCEEDED` or `FAILED` |
| `error_message` | The error text of a failed table. Empty for `SUCCEEDED`. |

</details>

### Step 5 — Create the pipeline and the loop

**Who:** you.  
**Starting state:** both notebooks exist, and `meta.run_plan` holds 5 rows.  
**Why:** the pipeline is the one thing that runs the whole load. Its first activities build the run plan, read it, and start a loop with one pass per table.

1. In your workspace, select **+ New item**, search for **Pipeline**, and create `pl_s17_ingest_mysql`.
2. From **Activities**, add a **Notebook** activity. On **General**, name it `run_plan`.
3. On **Settings**, select the notebook `nb_s17_plan`.

> [!WARNING]
> The parameter name must match the variable in the notebook's parameter cell exactly.

4. Under **Base parameters**, add one parameter of type **String**. It passes the run's ID into the notebook, so the run plan carries it:

   | Name | Value |
   |---|---|
   | `run_id` | `@pipeline().RunId` |

5. Add a **Lookup** activity. On **General**, name it `lkp_plan`. Drag the green **On success** handle (the check mark on the right edge of `run_plan`) onto `lkp_plan`.  
   *The Lookup must wait until the run plan is built.*
6. On **Settings**, set **Connection** to the Lakehouse `lh_ecomsphere_s17`. Set **Root folder** to **Tables**. Select the table `meta.run_plan`. Clear **First row only**.  
   *With it selected, the Lookup returns one row. You need every row of the run plan.*
7. Add a **ForEach** activity. On **General**, name it `foreach_table`. Drag the green **On success** handle from `lkp_plan` onto `foreach_table`.
8. On **Settings**, make sure **Sequential** is cleared and set **Batch count** to `4`.  
   *Four tables at once is faster, and doesn't open a connection for every table.*
9. Select the **Items** box. Select **Add dynamic content**, the link under the box, and enter this. It is the run plan that the Lookup read:

```text
@activity('lkp_plan').output.value
```

10. In the ForEach box, select the pencil icon.  
    *The inner canvas opens. Everything you add in the next two steps goes inside the loop.*

> [!TIP]
> If `meta.run_plan` isn't in the table list, select **Refresh**. The table exists after Step 3.

### Step 6 — Get the end of the window and set the copy source

**Who:** you.  
**Starting state:** you are inside the `foreach_table` loop. The inner canvas is empty.  
**Why:** a Lookup fixes where each table's window ends. Then the Copy activity reads each table from MySQL, for its window only. Inside the loop, `@item()` is the current row of the run plan.

1. Add a **Lookup** activity. On **General**, name it `lkp_upper_bound`.
2. On **Settings**, open the **Connection** list. Select your **Azure Database for MySQL** connection to the `ecomsphere` database.
   1. If you don't have one, select **More**, search for **Azure Database for MySQL**, and select it.
   2. Enter the full server host name from the database owner and the database name `ecomsphere`.
   3. Choose **Basic** authentication. Enter `fabric_reader_s13` and its password.
   4. Don't select a data gateway. Select **Connect**.
3. Under **Use query**, select **Query**. Select **Add dynamic content**, the link under the box, and enter this. `@{item().source_table}` puts the table name from the run plan into the query, so one query works for every table:

```text
SELECT DATE_FORMAT(MAX(updated_at), '%Y-%m-%d %H:%i:%s') AS new_watermark
FROM @{item().source_table}
```

4. Keep **First row only** selected.  
   *You need one value: the newest `updated_at`.*
5. Add a **Copy activity**. On **General**, name it `copy_table`. Drag the green **On success** handle from `lkp_upper_bound` onto `copy_table`.  
   *The copy needs the end of the window first.*
6. On **Source**, select the same MySQL connection. Under **Use query**, select **Query**.
7. Select **Add dynamic content** and paste this query. It reads one table's rows for its window, and adds `cdc_op` (the kind of change) and `record_hash`:

```text
SELECT t.*,
       CASE WHEN t.is_deleted = TRUE THEN 'D' ELSE 'U' END AS cdc_op,
       SHA2(CONCAT_WS('|', @{item().hash_columns}), 256) AS record_hash
FROM @{item().source_table} t
WHERE t.updated_at > '@{item().lower_bound}'
  AND t.updated_at <= '@{activity('lkp_upper_bound').output.firstRow.new_watermark}'
```

<details>
<summary><b>What changes from table to table in this query</b></summary>

Three parts come from the run plan, so the same query works for every table. The braces in `@{ }` put the value into the query text. A field that holds only an expression, such as **Items**, needs no braces.

- `@{item().source_table}` is the table to read.
- `@{item().hash_columns}` is the column list inside `CONCAT_WS`. `CONCAT_WS('|', ...)` joins the column values with `|` between them. `SHA2(..., 256)` turns that text into a 64-character fingerprint.
- `@{item().lower_bound}` is the window start: the watermark minus the overlap.

The window end comes from `lkp_upper_bound`. `cdc_op` is `D` for a soft-deleted row and `U` for everything else.

`shipment_status` is in the `hash_columns` of `ecomsphere.shipment`. Remember that: in Step 9 the column disappears from the source.

</details>

### Step 7 — Add the run columns and set the destination

**Who:** you.  
**Starting state:** you are inside the loop. `copy_table` has its source query.  
**Why:** the four run columns tag each Bronze row with the run that loaded it. The audit and the finish notebook both read them. The destination sends each table to its own Bronze table.

> [!WARNING]
> Each expression must start with `@`. A space before the `@` turns it into plain text.

1. On `copy_table`, under **Source → Advanced → Additional columns**, add the four columns in the table below. For each column:
   1. Select **+ New** and type the name.
   2. Set the **Value** list to **Custom**.
   3. Select the box to its right and choose **Add dynamic content**.
   4. Enter the expression from the table.

   | Name | Expression | What it records |
   |---|---|---|
   | `_ingest_ts` | `@utcNow()` | When Fabric wrote the row |
   | `pipeline_run_id` | `@pipeline().RunId` | Which run loaded the row |
   | `cdc_extracted_at` | `@pipeline().TriggerTime` | When this run started |
   | `cdc_window_end` | `@activity('lkp_upper_bound').output.firstRow.new_watermark` | The end of the window this copy used |

2. On **Destination**, select the Lakehouse `lh_ecomsphere_s17` and **Root folder → Tables**.
3. For the table, select **Edit**. In the schema box, enter `dbo`.  
   *`dbo` is the Lakehouse's default schema.*
4. In the table box, select **Add dynamic content**, the link under the box, and enter this. Each pass then writes to the Bronze table named in its run plan row:

```text
@item().bronze_table
```

> [!IMPORTANT]
> Use **Append**, not Overwrite. Bronze keeps every version it receives, including the repeats from the overlap.

5. Set **Table action** to **Append**. Leave **Mapping** empty.  
   *The copy matches columns by name and creates each Bronze table the first time it loads.*
6. On **General**, set **Retry** to `0`.  
   *A failure then shows at once. You turn retries on in Step 12.*
7. At the top of the canvas, select the pipeline name to return to the main canvas.

### Step 8 — Finish the pipeline

**Who:** you.  
**Starting state:** the main canvas shows `run_plan`, `lkp_plan`, and `foreach_table`, connected in that order.  
**Why:** the last activity moves the watermarks and writes the audit. Today it runs only if every table succeeded.

1. Add a **Notebook** activity. On **General**, name it `run_finish`.
2. Drag the green **On success** handle from `foreach_table` onto `run_finish`.  
   *On success means that one failed table stops the run before anything is recorded.*
3. On **Settings**, select the notebook `nb_s17_finish`.
4. Under **Base parameters**, add one parameter of type **String**:

   | Name | Value |
   |---|---|
   | `run_id` | `@pipeline().RunId` |

5. Select **Save**.

**Expected:** the canvas shows four activities in a chain: `run_plan` → `lkp_plan` → `foreach_table` → `run_finish`.

### Step 9 — Run 1: a renamed column breaks one table

**Why:** you can't see what a pipeline does about a failure until something fails. The database owner makes one small, realistic change. Then you run the pipeline and see what it leaves behind.

#### 9a — Database owner: rename one column

**Who:** the database owner, once, after everyone has finished Step 8.  
**Starting state:** MySQL holds the 41 rows from Step 1. `ecomsphere.shipment` has a column named `shipment_status`.  
**Why:** a source team renames a column. The `shipment` copy query names that column, so it fails. The other four tables are not touched.

1. Run this in MySQL as the admin user. It renames the column, then lists the columns of `shipment`:

```sql
ALTER TABLE ecomsphere.shipment RENAME COLUMN shipment_status TO status;

SHOW COLUMNS FROM ecomsphere.shipment;
```

**Expected:** the columns are `shipment_id`, `order_id`, `warehouse_id`, `status`, `updated_at`, and `is_deleted`. There is no `shipment_status`.

#### 9b — You: run the pipeline

**Who:** you.  
**Starting state:** `meta.run_plan` lists 5 tables. No Bronze table exists. `meta.cdc_watermark` has 5 rows, all `READY` at `1900-01-01`. The audit table is empty.

1. Predict before you run. `shipment` will fail. What will the other four tables do? What will the audit hold afterwards?
2. Select **Run**. Wait until the run ends.

**Expected:** the run ends **Failed**.

3. In the **Output** tab at the bottom of the canvas, find `foreach_table`. It shows **Failed**, with a general message that an inner activity failed.
4. Open the activity runs inside `foreach_table`. Find the `copy_table` run that failed and read its error.  
   *The error names the unknown column `shipment_status`. You had to open the loop to find out which table failed.*
5. Open `lh_ecomsphere_s17`. In the top-right corner of the ribbon, switch the view from **Lakehouse** to **SQL analytics endpoint**.
6. Select **New SQL query**, then run this query. It counts the rows in each Bronze table that exists:

```sql
SELECT 'bronze_customer' AS bronze_table, COUNT(*) AS bronze_rows FROM dbo.bronze_customer
UNION ALL SELECT 'bronze_orders',  COUNT(*) FROM dbo.bronze_orders
UNION ALL SELECT 'bronze_payment', COUNT(*) FROM dbo.bronze_payment
UNION ALL SELECT 'bronze_product', COUNT(*) FROM dbo.bronze_product;
```

> [!TIP]
> If a new table doesn't appear, select **Refresh** in the **Explorer** toolbar.

**Expected:** `bronze_customer` 8, `bronze_orders` 10, `bronze_payment` 10, `bronze_product` 5. That is 33 rows. The four healthy tables loaded in full. `bronze_shipment` doesn't exist.

7. In a new SQL query, count the audit rows:

```sql
SELECT COUNT(*) AS audit_rows
FROM governance.pipeline_run_audit;
```

**Expected:** `audit_rows` = 0. Nothing recorded the 33 rows that loaded.

8. In a new SQL query, read the watermarks:

```sql
SELECT source_object, last_successful_watermark_utc, status
FROM meta.cdc_watermark
ORDER BY source_object;
```

**Expected:** 5 rows. Every `last_successful_watermark_utc` is still `1900-01-01 00:00:00` and every `status` is `READY`. The four tables that loaded didn't move their watermarks.

<details>
<summary><b>Why the run left nothing behind</b></summary>

`foreach_table` finishes only when every pass is done. One failed pass makes the whole ForEach fail, but the other passes still run to the end. `run_finish` is joined with **On success**, so it is skipped. That is the only activity that writes the audit and moves the watermarks.

The result is the worst mix: rows are in Bronze, and no table knows about them. The next run starts from `1900-01-01` for all four tables and loads the same rows again.

</details>

### Step 10 — Create the failure notebook

**Who:** you.  
**Starting state:** `nb_s17_plan` and `nb_s17_finish` exist. The pipeline fails at `shipment`. `governance.pipeline_run_audit` is empty.  
**Why:** a failed table needs a row in the audit, with the error. This notebook writes that row. The pipeline will run it once for each table that fails.

> [!WARNING]
> Never run this notebook by hand. It needs a run plan row for the table, and the pipeline passes the values.

1. In the `lh_ecomsphere_s17` ribbon, select **Open notebook → New notebook**. Name it `nb_s17_log_failure`.
2. Paste this into the first cell. The three values are placeholders:

```python
run_id = "manual"
source_table = "ecomsphere.shipment"
error_message = ""
```

3. On that cell's toolbar, select **...** (More commands) → **Toggle parameter cell**.  
   *The pipeline passes the run ID, the table name, and the error text into this cell.*
4. Add a second cell. Paste this code. It looks up the table's window start in the run plan, then appends one `FAILED` row to the audit table with the error text:

```python
from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")

plan_row = spark.sql(f"""
SELECT bronze_table, lower_bound
FROM meta.run_plan
WHERE run_id = '{run_id}' AND source_table = '{source_table}'
""").first()

failure = (spark.createDataFrame(
        [(run_id, source_table, plan_row.bronze_table, plan_row.lower_bound,
          None, None, None, "FAILED", error_message)],
        "run_id string, source_table string, bronze_table string, window_start string, "
        "window_end string, rows_loaded long, new_versions long, status string, error_message string")
    .withColumn("audited_at", F.current_timestamp()))
failure.write.format("delta").mode("append").saveAsTable("governance.pipeline_run_audit")
```

5. Select **Save**.

<details>
<summary><b>Why the row holds no counts</b></summary>

A table that failed has no known `window_end`, `rows_loaded`, or `new_versions`, so those columns stay empty. Writing 0 would claim that the copy loaded nothing. The error text goes in through a data frame, not in a SQL string, because an error message can contain quote marks.

</details>

### Step 11 — Make the finish notebook skip failed tables

**Who:** you.  
**Starting state:** `nb_s17_finish` has three cells: the parameter cell, the watermark cell, and the audit cell. They treat every table as a success.  
**Why:** a failed table must keep its old watermark, or its missed rows would never load. The other tables should still move forward and be audited. The notebook also ends the run as **Failed**, so monitoring and alerts see the problem.

> [!WARNING]
> Don't run this notebook by hand. The pipeline runs it, and it needs the run's own `run_id`.

1. Open `nb_s17_finish`. Leave the first cell, the parameter cell, as it is.
2. Add a new cell directly below the first cell. Paste this code. It lists the tables that `log_failure` recorded as failed in this run:

```python
failed = [r.source_table for r in spark.sql(f"""
SELECT source_table
FROM governance.pipeline_run_audit
WHERE run_id = '{run_id}' AND status = 'FAILED'
""").collect()]

print("Failed tables:", failed)
```

3. In the next cell, the old second cell, select all the code and replace it with this. It is the same watermark code, with two lines added: a failed table is skipped.

```python
spark.conf.set("spark.sql.session.timeZone", "UTC")

plan = spark.sql(f"""
SELECT source_table, bronze_table
FROM meta.run_plan
WHERE run_id = '{run_id}'
""").collect()

for row in plan:
    if row.source_table in failed:
        continue

    newest = spark.sql(f"""
    SELECT date_format(MAX(to_timestamp(cdc_window_end)), 'yyyy-MM-dd HH:mm:ss')
    FROM dbo.{row.bronze_table}
    WHERE pipeline_run_id = '{run_id}'
    """).first()[0]

    new_watermark = f"TIMESTAMP '{newest}'" if newest else "last_successful_watermark_utc"

    spark.sql(f"""
    UPDATE meta.cdc_watermark
    SET last_successful_watermark_utc = {new_watermark},
        last_successful_run_id        = '{run_id}',
        last_successful_run_utc       = current_timestamp(),
        status                        = 'SUCCEEDED'
    WHERE source_object = '{row.source_table}'
    """)

display(spark.sql("""
SELECT source_object, last_successful_watermark_utc, status
FROM meta.cdc_watermark
ORDER BY source_object
"""))
```

4. In the next cell, the old third cell, select all the code and replace it with this. It is the same audit code, with two lines added: a failed table is skipped, because `log_failure` already wrote its row.

```python
from pyspark.sql import functions as F

plan = spark.sql(f"""
SELECT source_table, bronze_table, lower_bound
FROM meta.run_plan
WHERE run_id = '{run_id}'
""").collect()

audit_rows = []
for row in plan:
    if row.source_table in failed:
        continue

    bronze = spark.table(f"dbo.{row.bronze_table}")
    this_run = bronze.filter(f"pipeline_run_id = '{run_id}'")
    earlier = bronze.filter(f"pipeline_run_id <> '{run_id}'")

    new_versions = (this_run.select("record_hash").distinct()
                    .join(earlier.select("record_hash").distinct(), "record_hash", "left_anti")
                    .count())
    window_end = this_run.agg(F.max("cdc_window_end")).first()[0]

    audit_rows.append((run_id, row.source_table, row.bronze_table, row.lower_bound,
                       window_end, this_run.count(), new_versions, "SUCCEEDED", None))

audit = (spark.createDataFrame(
            audit_rows,
            "run_id string, source_table string, bronze_table string, window_start string, "
            "window_end string, rows_loaded long, new_versions long, status string, error_message string")
         .withColumn("audited_at", F.current_timestamp()))
audit.write.format("delta").mode("append").saveAsTable("governance.pipeline_run_audit")
```

5. Add a new cell at the bottom. Paste this code. It runs last, after everything is written. It ends the notebook with an error when a table failed, so the pipeline run ends as **Failed**:

```python
if failed:
    raise Exception(f"{len(failed)} table(s) failed in run {run_id}: " + ", ".join(sorted(failed)))
```

> [!NOTE]
> Don't wrap that line in `try`. The error must reach the pipeline.

6. Select **Save**.

### Step 12 — Catch failures in the pipeline

**Who:** you.  
**Starting state:** the pipeline has four activities in a chain. `run_finish` is joined to `foreach_table` with **On success**. `copy_table` has **Retry** set to 0.  
**Why:** two changes. A failed copy must call the failure notebook, and the finish notebook must run even when a table failed. A retry also absorbs a short glitch before the table is called failed.

Hover over an activity to see its handles on the right edge. There are four, each with its own colour: gray **On skip**, green **On success**, red **On fail**, and blue **On completion**.

1. Open `pl_s17_ingest_mysql`. In the `foreach_table` box, select the pencil icon.
2. Add a **Notebook** activity. On **General**, name it `log_failure`.
3. Drag the red **On fail** handle from `copy_table` onto `log_failure`.  
   *`log_failure` runs only when the copy failed.*
4. On **Settings**, select the notebook `nb_s17_log_failure`.
5. Under **Base parameters**, add three parameters of type **String**. For each value, select **Add dynamic content**, the link under the box:

   | Name | Value | What it passes |
   |---|---|---|
   | `run_id` | `@pipeline().RunId` | The run's ID |
   | `source_table` | `@item().source_table` | The table of this pass |
   | `error_message` | `@activity('copy_table').error.message` | The text of the copy's error |

6. Select the `copy_table` activity. On **General**, set **Retry** to `1` and **Retry interval (sec)** to `30`.  
   *A short glitch, such as a dropped connection, gets one more try.*
7. At the top of the canvas, select the pipeline name to return to the main canvas.
8. Select the green line between `foreach_table` and `run_finish`, and press **Delete**.  
   *That line says: run the finish notebook only if the loop succeeded.*
9. Drag the blue **On completion** handle from `foreach_table` onto `run_finish`. Select **Save**.  
   *The finish notebook now runs whether the loop passed or not.*

**Expected:** the main canvas shows `run_plan` → `lkp_plan` → `foreach_table` → `run_finish`, and the last arrow is **On completion**. Inside the loop, `copy_table` has a red arrow to `log_failure`.

<details>
<summary><b>What the pipeline does with a failure now</b></summary>

- A failed copy runs `log_failure`, which writes the `FAILED` audit row.
- The other passes carry on, as before. The loop ends when every pass is done.
- `run_finish` runs after the loop, whatever the loop reports. It skips the failed table, moves the other watermarks, writes their audit rows, and ends with an error. That error is what makes the run **Failed**.

**Retry** runs the failed activity again after the interval. It helps with a glitch. It does not help with a fault that stays, such as a renamed column: the copy fails again, and the run takes about 30 seconds longer.

A retry is safe here because Bronze keeps repeats. If a failed copy had written some rows before it stopped, the retry writes them again with the same `record_hash`. Step 15 shows that this adds rows but no versions.

</details>

### Step 13 — Run 2: the same failure, now recorded

**Who:** you.  
**Starting state:** the pipeline is changed. MySQL still has the renamed column. Bronze holds 33 rows from Run 1 in four tables. The audit table is empty. All watermarks are `1900-01-01`.  
**Why:** the break is the same as in Run 1. This run shows what the new pipeline records.

1. Predict before you run. The four healthy tables start from `1900-01-01` again, because Run 1 moved no watermark. How many rows will the audit say they loaded, and how many of those will be new versions?
2. Select **Run**. Wait until the run ends.

**Expected:** the run ends **Failed**. `run_finish` ran, and it is the activity that failed.

3. Open `lh_ecomsphere_s17`. In the top-right corner of the ribbon, switch the view from **Lakehouse** to **SQL analytics endpoint**.
4. Select **New SQL query**, then run this query. The subquery finds the newest run in the audit table, and the main query lists that run's rows:

```sql
SELECT source_table, window_start, window_end, rows_loaded, new_versions, status, error_message
FROM governance.pipeline_run_audit
WHERE run_id = (SELECT TOP 1 run_id FROM governance.pipeline_run_audit ORDER BY audited_at DESC)
ORDER BY source_table;
```

**Expected:** 5 rows.

| `source_table` | `window_start` | `window_end` | `rows_loaded` | `new_versions` | `status` |
|---|---|---|---:|---:|---|
| `ecomsphere.customer` | 1900-01-01 00:00:00 | 2026-12-09 09:07:00 | 8 | 0 | `SUCCEEDED` |
| `ecomsphere.orders` | 1900-01-01 00:00:00 | 2026-12-09 09:09:00 | 10 | 0 | `SUCCEEDED` |
| `ecomsphere.payment` | 1900-01-01 00:00:00 | 2026-12-09 09:09:00 | 10 | 0 | `SUCCEEDED` |
| `ecomsphere.product` | 1900-01-01 00:00:00 | 2026-12-09 09:04:00 | 5 | 0 | `SUCCEEDED` |
| `ecomsphere.shipment` | 1900-01-01 00:00:00 | empty | empty | empty | `FAILED` |

   `error_message` is empty for the four `SUCCEEDED` rows. For `shipment` it holds the error text, which names the unknown column `shipment_status`.

5. In a new SQL query, add up the run:

```sql
SELECT SUM(rows_loaded) AS rows_loaded, SUM(new_versions) AS new_versions
FROM governance.pipeline_run_audit
WHERE run_id = (SELECT TOP 1 run_id FROM governance.pipeline_run_audit ORDER BY audited_at DESC);
```

**Expected:** `rows_loaded` = 33, `new_versions` = 0.

6. In a new SQL query, read the watermarks:

```sql
SELECT source_object, last_successful_watermark_utc, status
FROM meta.cdc_watermark
ORDER BY source_object;
```

**Expected:** 5 rows. Four tables moved forward and are `SUCCEEDED`. `shipment` is still `1900-01-01 00:00:00`, `READY`.

| `source_object` | `last_successful_watermark_utc` | `status` |
|---|---|---|
| `ecomsphere.customer` | 2026-12-09 09:07:00 | `SUCCEEDED` |
| `ecomsphere.orders` | 2026-12-09 09:09:00 | `SUCCEEDED` |
| `ecomsphere.payment` | 2026-12-09 09:09:00 | `SUCCEEDED` |
| `ecomsphere.product` | 2026-12-09 09:04:00 | `SUCCEEDED` |
| `ecomsphere.shipment` | 1900-01-01 00:00:00 | `READY` |

<details>
<summary><b>Why 33 rows loaded and 0 are new</b></summary>

Run 1 had already put these 33 versions into Bronze, but it recorded nothing. Run 2 read them again from `1900-01-01`, because their watermarks never moved. `new_versions` counts versions that Bronze had never received. All 33 had arrived in Run 1, so Run 2 reports 0.

Bronze now holds each of the 33 rows twice. That is safe: both copies carry the same `record_hash`, and Silver (Session 20) keeps one.

The watermark of `shipment` did not move, on purpose. If it had, the run would skip every `shipment` row older than the window end, and those rows would never load.

</details>

### Step 14 — Fix the source and run again

**Why:** a rerun is safe only when the failed table kept its old watermark. The owner repairs the source, and you run the same pipeline again with no change.

#### 14a — Database owner: rename the column back

**Who:** the database owner, once, after everyone has finished Step 13.  
**Starting state:** `ecomsphere.shipment` has the column `status`.

1. Run this in MySQL as the admin user. It renames the column back, then lists the columns of `shipment`:

```sql
ALTER TABLE ecomsphere.shipment RENAME COLUMN status TO shipment_status;

SHOW COLUMNS FROM ecomsphere.shipment;
```

**Expected:** the columns are `shipment_id`, `order_id`, `warehouse_id`, `shipment_status`, `updated_at`, and `is_deleted`.

#### 14b — You: Run 3

**Who:** you.  
**Starting state:** MySQL has `shipment_status` again. Four watermarks are set (customer 09:07, orders 09:09, payment 09:09, product 09:04). `shipment` is at `1900-01-01`. The audit holds one run: 4 `SUCCEEDED` rows and 1 `FAILED` row.

1. Predict before you run. Which tables will load rows, and which of those rows will be new versions? Think about the overlap of each table.
2. In `pl_s17_ingest_mysql`, select **Run**. Don't change anything first. Wait until the run ends.

**Expected:** all activities succeed. The run ends **Succeeded**.

3. Open `lh_ecomsphere_s17`. In the top-right corner of the ribbon, switch the view from **Lakehouse** to **SQL analytics endpoint**.
4. Select **New SQL query**, then run this query. It lists the rows of the newest run:

```sql
SELECT source_table, window_start, window_end, rows_loaded, new_versions, status
FROM governance.pipeline_run_audit
WHERE run_id = (SELECT TOP 1 run_id FROM governance.pipeline_run_audit ORDER BY audited_at DESC)
ORDER BY source_table;
```

**Expected:** 5 rows, all `SUCCEEDED`.

| `source_table` | `window_start` | `window_end` | `rows_loaded` | `new_versions` |
|---|---|---|---:|---:|
| `ecomsphere.customer` | 2026-12-09 09:07:00 | empty | 0 | 0 |
| `ecomsphere.orders` | 2026-12-09 09:04:00 | 2026-12-09 09:09:00 | 5 | 0 |
| `ecomsphere.payment` | 2026-12-09 09:04:00 | 2026-12-09 09:09:00 | 5 | 0 |
| `ecomsphere.product` | 2026-12-09 09:04:00 | empty | 0 | 0 |
| `ecomsphere.shipment` | 1900-01-01 00:00:00 | 2026-12-09 09:07:00 | 8 | 8 |

5. In a new SQL query, add up the run:

```sql
SELECT SUM(rows_loaded) AS rows_loaded, SUM(new_versions) AS new_versions
FROM governance.pipeline_run_audit
WHERE run_id = (SELECT TOP 1 run_id FROM governance.pipeline_run_audit ORDER BY audited_at DESC);
```

**Expected:** `rows_loaded` = 18, `new_versions` = 8.

<details>
<summary><b>Reading the Run 3 audit</b></summary>

| Table | What the row tells you |
|---|---|
| `ecomsphere.shipment` | The failed table loaded in full from `1900-01-01`: 8 rows, all new. Nothing was lost, because its watermark never moved. |
| `ecomsphere.orders` and `ecomsphere.payment` | 5 rows each and 0 new. The 5-minute overlap read rows that Bronze already had. This is the cost of the overlap. |
| `ecomsphere.customer` and `ecomsphere.product` | 0 rows. Their overlap is 0 and nothing changed, so there was nothing to load. |

</details>

### Step 15 — Prove the rerun was safe

**Who:** you.  
**Starting state:** three runs are done. Bronze holds repeats from Runs 1 and 2 and from the overlap. MySQL holds 8, 5, 10, 10, and 8 rows in the five tables.  
**Why:** a safe rerun means the repeats add rows but no versions. If that holds, Bronze never lost a version and never invented one.

1. Open `lh_ecomsphere_s17`. In the top-right corner of the ribbon, switch the view from **Lakehouse** to **SQL analytics endpoint**.
2. Select **New SQL query**, then run this query. It counts the rows in each Bronze table and the distinct versions among them:

```sql
SELECT 'bronze_customer' AS bronze_table, COUNT(*) AS bronze_rows, COUNT(DISTINCT record_hash) AS versions FROM dbo.bronze_customer
UNION ALL SELECT 'bronze_orders',   COUNT(*), COUNT(DISTINCT record_hash) FROM dbo.bronze_orders
UNION ALL SELECT 'bronze_payment',  COUNT(*), COUNT(DISTINCT record_hash) FROM dbo.bronze_payment
UNION ALL SELECT 'bronze_product',  COUNT(*), COUNT(DISTINCT record_hash) FROM dbo.bronze_product
UNION ALL SELECT 'bronze_shipment', COUNT(*), COUNT(DISTINCT record_hash) FROM dbo.bronze_shipment;
```

**Expected:** 5 rows. `versions` matches the number of rows in the MySQL table. Every extra Bronze row is a repeat.

| `bronze_table` | `bronze_rows` | `versions` | MySQL rows |
|---|---:|---:|---:|
| `bronze_customer` | 16 | 8 | 8 |
| `bronze_orders` | 25 | 10 | 10 |
| `bronze_payment` | 25 | 10 | 10 |
| `bronze_product` | 10 | 5 | 5 |
| `bronze_shipment` | 8 | 8 | 8 |

Bronze holds 84 rows for 41 versions. Nothing is missing, and nothing was invented.

### Start again

1. **MySQL (database owner):** run the [seed script in Step 1](#step-1--seed-the-five-source-tables) again. It replaces the five tables, so the column name `shipment_status` comes back.
2. **Fabric:** open `nb_s17_setup` and run the three cells, one by one. The control, watermark, and audit tables are recreated.
3. In `nb_s17_setup`, add a new cell, paste this code, and run it. It removes everything the pipeline created:

```python
for row in spark.sql("SELECT bronze_table FROM meta.pipeline_config").collect():
    spark.sql(f"DROP TABLE IF EXISTS dbo.{row.bronze_table}")

spark.sql("DROP TABLE IF EXISTS meta.run_plan")
```

4. Open `nb_s17_plan` and select **Run all**. This rebuilds `meta.run_plan`, so the pipeline's Lookup has a table to read.

## Check your understanding

1. In Run 2, the audit says 33 rows loaded and 0 new. Which run delivered those versions, and why wasn't it recorded?
2. `shipment` kept its old watermark in Run 2. What would have gone wrong if the finish notebook had moved it?
3. A retry of 1 would not have fixed Run 2. When does a retry help, and why is it safe to retry a copy that writes to Bronze?

## FAQ

<details>
<summary><b>Why does the run end Failed when four tables loaded?</b></summary>

A run that says **Succeeded** while a table is missing hides the problem. Monitoring and alerts read the run status. The finish notebook records everything first, then ends with an error, so the audit is complete and the run still draws attention.

</details>

<details>
<summary><b>Why does <code>run_finish</code> use On completion?</b></summary>

**On success** would skip it when the loop reports a failure. **On completion** runs it after the loop whatever happened, so the tables that loaded still get their audit rows and watermarks.

</details>

<details>
<summary><b>Which failures does this catch?</b></summary>

Failures of `copy_table`: a bad column, a missing table, a refused read, a timeout. It does not catch a failure of `lkp_upper_bound`. Then no failure row is written. `run_finish` would list that table as `SUCCEEDED` with 0 rows, and its watermark would not move. To cover it, add a second `log_failure` activity on the red **On fail** handle of `lkp_upper_bound`. Use `@activity('lkp_upper_bound').error.message` as the error text.

</details>

<details>
<summary><b>Can I restart from the failed activity in the Monitoring hub?</b></summary>

The Monitoring hub can rerun a pipeline from its failed activity or from a selected one. Here a plain rerun of the whole pipeline is enough and safer to explain. Every table starts from its own watermark, so a table that already succeeded reads only its overlap, and a table that failed reads what it missed. The design makes the rerun safe, not the restart option.

</details>

<details>
<summary><b>What if an error is not worth a retry?</b></summary>

A renamed column, a missing table, and a wrong password will fail every time. A retry only adds waiting. Keep the retry count small, such as 1 or 2, and let the failure path record the rest.

</details>

<details>
<summary><b>How do I add a table?</b></summary>

Give the copy login `SELECT` on it, then add one row to `meta.pipeline_config` with `is_active` = 1. The next run adds its watermark row, copies it from `1900-01-01`, and writes its audit row. The pipeline and the notebooks don't change. The table needs an `updated_at` column and an `is_deleted` column, because the copy query uses both.

</details>

**Exam note.** DP-700 asks you to design orchestration patterns with notebooks and pipelines, and to identify and resolve pipeline and notebook errors. Today an activity's outcome decided what ran next: **On success**, **On fail**, and **On completion**. A failed copy logged itself, a notebook ended the run as failed after the bookkeeping, and a retry covered short glitches. A rerun was safe because state moved only after a table succeeded.

## References

- [Fabric — Activity overview (dependencies and retries)](https://learn.microsoft.com/en-us/fabric/data-factory/activity-overview)
- [Fabric — Activity retries](https://learn.microsoft.com/en-us/fabric/data-factory/activity-retries)
- [Fabric — Pipeline canvas](https://learn.microsoft.com/en-us/fabric/data-factory/pipeline-canvas-experience)
- [Fabric — Monitor pipeline runs](https://learn.microsoft.com/en-us/fabric/data-factory/monitor-pipeline-runs)
- [Fabric — ForEach activity](https://learn.microsoft.com/en-us/fabric/data-factory/foreach-activity)
- [Fabric — Lookup activity](https://learn.microsoft.com/en-us/fabric/data-factory/lookup-activity)
- [Fabric — Notebook activity](https://learn.microsoft.com/en-us/fabric/data-factory/notebook-activity)
- [Fabric — Monitor Copy activity](https://learn.microsoft.com/en-us/fabric/data-factory/monitor-copy-activity)
- [Fabric — Azure Database for MySQL in a Copy activity](https://learn.microsoft.com/en-us/fabric/data-factory/connector-azure-database-for-mysql-copy-activity)
- [Fabric — Lakehouse destination and table actions](https://learn.microsoft.com/en-us/fabric/data-factory/connector-lakehouse-copy-activity)
- [Fabric — Expressions and functions](https://learn.microsoft.com/en-us/fabric/data-factory/expression-language)
- [Fabric — SQL analytics endpoint metadata sync](https://learn.microsoft.com/en-us/fabric/data-engineering/sql-analytics-endpoint-metadata-sync)
- [MySQL 8.0 — ALTER TABLE … RENAME COLUMN](https://dev.mysql.com/doc/refman/8.0/en/alter-table.html)
