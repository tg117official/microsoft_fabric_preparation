# Session 15 — Overlap Windows, Soft Deletes, and Safe Reruns

**60 minutes · Azure Database for MySQL · Fabric pipeline · Lakehouse · Notebook · SQL analytics endpoint**

In Session 14 your watermark pipeline read 10 rows, then 2, then 0. It looked perfect. In production, three things can still go wrong without any error: an order that MySQL saves late is skipped, a deleted order stays in your data, and a rerun copies rows again. Today you build the pipeline again, watch it lose an order, and then make it catch late rows, carry deletes, and rerun safely.

**By the end** your Bronze table holds every order version that MySQL saved, including the late one and the deleted one. A latest-state query over Bronze matches MySQL, and a rerun doesn't change that result.

| Time | What you do | Section |
|---|---|---|
| 0–5 min | See the three gaps in a plain watermark | [Three gaps in a plain watermark](#three-gaps-in-a-plain-watermark) |
| 5–10 min | Reset the source and create the watermark table | [Steps 1–2](#step-1--reset-the-source) |
| 10–25 min | Build the pipeline | [Steps 3–6](#step-3--create-the-watermark-update-notebook) |
| 25–37 min | Run 1, then watch run 2 miss a late order | [Steps 7–8](#step-7--run-1-the-first-load) |
| 37–45 min | Turn on the overlap window and catch it | [Step 9](#step-9--run-3-turn-on-the-overlap-window) |
| 45–52 min | Carry a soft delete; see a hard delete slip through | [Step 10](#step-10--run-4-a-soft-delete-and-a-hard-delete) |
| 52–56 min | Rerun and prove nothing changed | [Step 11](#step-11--run-5-rerun-safely) |
| 56–60 min | Recall questions and FAQ | [Check your understanding](#check-your-understanding) |

## Three gaps in a plain watermark

| Gap | What happens with the Session 14 pipeline | Today's fix |
|---|---|---|
| **Late commit** | A row can be saved after the run, with a `last_modified` older than the watermark. The next run starts after the watermark, so it never reads that row. | An **overlap window** |
| **Delete** | A deleted row no longer exists in MySQL, so no query can find it. Bronze keeps the old row as if it were still active. | A **soft delete** flag, `is_deleted`, carried into Bronze |
| **Rerun** | Reading the same window again copies the same rows again. | `record_hash` and a **latest-state** check |

The terms you'll use today:

- An **overlap window** moves the start of each run back by a few minutes, so the pipeline reads a short stretch again. Today it is 5 minutes.
- A **hard delete** removes the row with `DELETE`. A **soft delete** keeps the row and sets a flag, here `is_deleted = 1`. It also updates `last_modified`, so the pipeline sees the change.
- `cdc_op` labels each Bronze row: `D` for a deleted row, `U` for any other change. **CDC** stands for change data capture.
- `record_hash` is a fingerprint of the row's values. Two Bronze rows with the same `record_hash` are the same version of the same order.
- The **latest state** is the newest version of each order. Reports use it. Silver will store it in Session 20. Today you only query it.

```text
            overlap        new changes
        |<-- 5 min -->|------------------>|
      09:07         09:12               09:20
 watermark − 5    watermark        upper bound
```

## What you need

| Item | Value in this lesson | Where you get it |
|---|---|---|
| Fabric workspace | A workspace on an active Trial or paid capacity | Your own workspace, or the class workspace |
| MySQL server | The full host name, such as `<server-name>.mysql.database.azure.com` | The database owner. Session 13, Appendix A, shows how to create your own. |
| Copy login | `fabric_reader_s13` and its password, with `SELECT` on `ecomsphere.orders` | The database owner. Step 1 creates it on a new server. |
| MySQL connection in Fabric | The **Azure Database for MySQL** connection from Session 13 | Reuse it. To create it again, follow Session 13, Step 4. |

Every Fabric item today is new and ends in `_s15`. Nothing from Session 14 is needed.

| Role | What they do today |
|---|---|
| **Database owner** | Resets `orders`, adds a late order, and deletes two orders between your runs |
| **Copy login** | Reads `ecomsphere.orders` for Fabric. It can't change data. |

---

## Exercise

### Step 1 — Reset the source

**Who:** the database owner, once for the whole class.

The `orders` table gets one new column, `is_deleted`. Every order starts at 0, which means not deleted.

1. Sign in to the server as the admin user.
2. Run this script. It drops the old table and creates it again with 10 orders.

```sql
DROP TABLE IF EXISTS ecomsphere.orders;

CREATE DATABASE IF NOT EXISTS ecomsphere;
USE ecomsphere;

CREATE TABLE orders (
    order_id INT NOT NULL PRIMARY KEY,
    customer_id INT NOT NULL,
    order_status VARCHAR(20) NOT NULL,
    total_amount DECIMAL(12,2) NOT NULL,
    last_modified DATETIME NOT NULL
        DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    is_deleted TINYINT NOT NULL DEFAULT 0
);

INSERT INTO orders (order_id, customer_id, order_status, total_amount, last_modified)
VALUES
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

SELECT COUNT(*) AS source_rows, SUM(is_deleted) AS deleted_rows FROM orders;
```

**Expected in MySQL:** `source_rows` = 10, `deleted_rows` = 0.

> [!NOTE]
> **Existing server:** stop here. The copy login keeps its grant when the table is dropped and created again.
>
> **New server:** also do items 3 and 4.

3. **New server only.** Create the copy login, as in Session 13:

```sql
CREATE USER 'fabric_reader_s13'@'%' IDENTIFIED BY RANDOM PASSWORD REQUIRE SSL;
GRANT SELECT ON ecomsphere.orders TO 'fabric_reader_s13'@'%';
SHOW GRANTS FOR 'fabric_reader_s13'@'%';
```

4. **New server only.** Copy the generated password from the result. It appears once. Send it to each learner privately.

### Step 2 — Create the Lakehouse and the watermark table

**Who:** you.

1. In your workspace, select **+ New item → Lakehouse**. Name it `lh_ecomsphere_s15`. Leave **Lakehouse schemas** selected. Select **Create**.
2. In the Lakehouse ribbon, select **Open notebook → New notebook**. Rename the notebook `nb_s15_setup`.
3. Paste the code below into the first cell and run it.

```python
spark.conf.set("spark.sql.session.timeZone", "UTC")

spark.sql("CREATE SCHEMA IF NOT EXISTS meta")

spark.sql("""
CREATE TABLE IF NOT EXISTS meta.cdc_watermark (
    source_system                 STRING,
    source_object                 STRING,
    watermark_column              STRING,
    last_successful_watermark_utc TIMESTAMP,
    overlap_minutes               INT,
    last_successful_run_id        STRING,
    last_successful_run_utc       TIMESTAMP,
    status                        STRING
) USING DELTA
""")

spark.sql("DELETE FROM meta.cdc_watermark WHERE source_object = 'ecomsphere.orders'")
spark.sql("""
INSERT INTO meta.cdc_watermark VALUES
    ('mysql_ecomsphere', 'ecomsphere.orders', 'last_modified',
     TIMESTAMP '1900-01-01 00:00:00', 0, NULL, NULL, 'READY')
""")

display(spark.sql("SELECT * FROM meta.cdc_watermark"))
```

**Expected:** one row for `ecomsphere.orders` with `last_successful_watermark_utc` = `1900-01-01 00:00:00`, `overlap_minutes` = 0, and status `READY`.

<details>
<summary><b>What's new compared with Session 14</b></summary>

- The table has one new column, `overlap_minutes`. The pipeline reads it on every run.
- It starts at 0, so the first runs behave exactly like Session 14. In Step 9 you change it to 5 without touching the pipeline.
- The rest is the same: times in UTC, a separate `meta` schema for control tables, and a delete-then-insert pair so the cell is safe to run again.

</details>

### Step 3 — Create the watermark update notebook

**Who:** you.

This notebook is the same as in Session 14. It moves the watermark forward at the end of a successful run.

1. In the `lh_ecomsphere_s15` ribbon, select **Open notebook → New notebook**. Name it `nb_s15_update_watermark`.
2. Paste this into the first cell:

```python
new_watermark = "1900-01-01 00:00:00"
run_id = "manual"
source_object = "ecomsphere.orders"
```

3. On that cell's toolbar, select **...** (More commands) → **Toggle parameter cell**. The cell is now marked **Parameters**. When the pipeline runs this notebook, it replaces two of these values: `new_watermark` and `run_id`.
4. Add a second cell:

```python
spark.conf.set("spark.sql.session.timeZone", "UTC")

spark.sql(f"""
UPDATE meta.cdc_watermark
SET last_successful_watermark_utc = TIMESTAMP '{new_watermark}',
    last_successful_run_id        = '{run_id}',
    last_successful_run_utc       = current_timestamp(),
    status                        = 'SUCCEEDED'
WHERE source_object = '{source_object}'
""")

display(spark.sql("""
SELECT source_object, last_successful_watermark_utc, last_successful_run_id, status
FROM meta.cdc_watermark
"""))
```

> [!WARNING]
> Don't run this notebook by hand. The pipeline runs it in Step 6.

### Step 4 — Read the old and new watermarks

**Who:** you.

The pipeline `pl_s15_orders_cdc` has the same four activities as in Session 14. Only the copy query changes.

```mermaid
flowchart LR
    A["lkp_old_watermark<br/>Where did we stop?<br/>How much overlap?"] --> C["copy_orders_cdc<br/>Rows in the window"]
    B["lkp_new_watermark<br/>Where does MySQL end now?"] --> C
    C -->|On success| D["run_update_watermark<br/>Move the watermark"]
```

**Create the pipeline**

1. Create a pipeline named `pl_s15_orders_cdc`.

**Lookup 1 — the old watermark and the overlap**

2. From **Activities**, add a **Lookup** activity. Name it `lkp_old_watermark`.
3. On **Settings**, select the connection for `lh_ecomsphere_s15`. Choose **Tables** and the table `meta.cdc_watermark`.
4. Keep **First row only** selected.

**Lookup 2 — the new watermark (upper bound)**

5. Add a second **Lookup** activity. Name it `lkp_new_watermark`.
6. On **Settings**, select the MySQL connection. Under **Use query**, select **Query** and enter:

```sql
SELECT DATE_FORMAT(MAX(last_modified), '%Y-%m-%d %H:%i:%s') AS new_watermark
FROM ecomsphere.orders
```

7. Keep **First row only** selected.

### Step 5 — Copy the changes with an overlap

**Who:** you.

1. Add a **Copy activity** named `copy_orders_cdc`.
2. Connect both Lookups to it: drag the **On success** handle from each Lookup onto the Copy activity.
3. **Source:** select the MySQL connection. Under **Use query**, select **Query**. Select **Add dynamic content** and paste:

```text
SELECT order_id, customer_id, order_status, total_amount, last_modified, is_deleted,
       CASE WHEN is_deleted = 1 THEN 'D' ELSE 'U' END AS cdc_op,
       SHA2(CONCAT_WS('|', order_id, customer_id, order_status, total_amount, last_modified, is_deleted), 256) AS record_hash
FROM ecomsphere.orders
WHERE last_modified > DATE_SUB(CAST('@{formatDateTime(activity('lkp_old_watermark').output.firstRow.last_successful_watermark_utc, 'yyyy-MM-dd HH:mm:ss')}' AS DATETIME), INTERVAL @{activity('lkp_old_watermark').output.firstRow.overlap_minutes} MINUTE)
  AND last_modified <= '@{activity('lkp_new_watermark').output.firstRow.new_watermark}'
```

<details>
<summary><b>What's new in this query</b></summary>

- `is_deleted` is copied as it is. Bronze sees the flag.
- `CASE WHEN is_deleted = 1 THEN 'D' ELSE 'U' END AS cdc_op` labels each row. A query sees only the current row, so it can't tell a new order from a changed one. `U` covers both.
- `CONCAT_WS('|', ...)` joins the column values with `|` between them. `SHA2(..., 256)` turns that text into a 64-character fingerprint. If any value changes, the fingerprint changes.
- The lower bound is now `DATE_SUB(watermark, INTERVAL overlap MINUTE)`. With overlap 0 it is the Session 14 window. With overlap 5 the run starts 5 minutes earlier.
- The upper bound is the same as in Session 14: the newest `last_modified` when the run starts.

</details>

4. Under **Advanced → Additional columns**, add the three columns in the table below. For each column:
   1. Select **+ New** and type the name.
   2. Set the **Value** list to **Custom**.
   3. Select the box to its right and choose **Add dynamic content**.
   4. Enter the expression.

   | Name | Expression | What it records |
   |---|---|---|
   | `_ingest_ts` | `@utcNow()` | When Fabric wrote the row |
   | `pipeline_run_id` | `@pipeline().RunId` | Which pipeline run loaded the row |
   | `cdc_extracted_at` | `@pipeline().TriggerTime` | When this run started extracting changes |

> [!WARNING]
> The expression must start with `@`. A space before the `@` turns it into plain text.

5. **Destination:** Lakehouse `lh_ecomsphere_s15`, **Root folder → Tables**, **New** table `dbo.bronze_orders_s15`, **Table action → Append**.

> [!IMPORTANT]
> Use **Append**, not Overwrite. Bronze keeps every version it receives, including the repeats from the overlap.

6. **Mapping:** select **Import schemas**. Check that 11 columns appear: the eight from the query and the three lineage columns.

### Step 6 — Move the watermark last

**Who:** you.

1. Add a **Notebook** activity named `run_update_watermark`.
2. Drag the **On success** handle from `copy_orders_cdc` onto it.
3. On **Settings**, select the notebook `nb_s15_update_watermark`.
4. Under **Base parameters**, add two parameters of type **String**:

   | Name | Value |
   |---|---|
   | `new_watermark` | `@activity('lkp_new_watermark').output.firstRow.new_watermark` |
   | `run_id` | `@pipeline().RunId` |

> [!WARNING]
> The names must match the variables in the notebook's parameter cell exactly.

5. Select **Save**.

### Step 7 — Run 1: the first load

**Who:** you.

1. Select **Run**.
2. When the run finishes, open the details of `copy_orders_cdc` in the **Output** tab.

**Expected:** all four activities succeed. The copy reads **10** rows and writes **10**.

3. In the SQL analytics endpoint of `lh_ecomsphere_s15`, run:

```sql
SELECT COUNT(*) AS bronze_rows,
       COUNT(DISTINCT record_hash) AS distinct_versions,
       COUNT(DISTINCT order_id) AS orders
FROM dbo.bronze_orders_s15;

SELECT source_object, last_successful_watermark_utc, overlap_minutes, status
FROM meta.cdc_watermark;
```

> [!TIP]
> If a new table doesn't appear, select **Refresh** in the **Explorer** toolbar.

**Expected:** `bronze_rows` = 10, `distinct_versions` = 10, `orders` = 10. The watermark is `2026-12-09 09:09:00`, overlap 0, status `SUCCEEDED`.

### Step 8 — Run 2: a late order is missed

#### 8a — Database owner: add two orders

**Who:** the database owner, once, after everyone has finished run 1.

Order `1011` is a normal new order. Order `1012` is the late one: its checkout started at 09:08:30, but MySQL saved it only after run 1 had finished.

1. Run:

```sql
INSERT INTO ecomsphere.orders (order_id, customer_id, order_status, total_amount, last_modified)
VALUES
    (1011, 209, 'PLACED', 310.00, '2026-12-09 09:12:00'),
    (1012, 210, 'PAID',   145.00, '2026-12-09 09:08:30');

SELECT COUNT(*) AS source_rows FROM ecomsphere.orders;
```

**Expected in MySQL:** `source_rows` = 12.

#### 8b — You: run and look for order 1012

1. Predict before you run: the overlap is still 0. Which orders will the copy read?
2. Select **Run** on `pl_s15_orders_cdc`.

**Expected:** the copy reads **1** row, order `1011`. The run succeeds.

3. In the SQL analytics endpoint, look for the late order:

```sql
SELECT order_id, last_modified
FROM dbo.bronze_orders_s15
WHERE order_id = 1012;
```

**Expected:** no rows.

4. Run the Step 7 queries again:

```sql
SELECT COUNT(*) AS bronze_rows,
       COUNT(DISTINCT record_hash) AS distinct_versions,
       COUNT(DISTINCT order_id) AS orders
FROM dbo.bronze_orders_s15;

SELECT source_object, last_successful_watermark_utc, overlap_minutes, status
FROM meta.cdc_watermark;
```

**Expected:** `bronze_rows` = 11, `orders` = 11. The watermark is `2026-12-09 09:12:00`.

MySQL has 12 orders. Bronze has 11. Every activity succeeded, yet order `1012` is lost.

<details>
<summary><b>Why the watermark skipped order 1012</b></summary>

Run 2 read the window after `09:09:00` and up to `09:12:00`. Order `1012` has `last_modified` = `09:08:30`, which is before the window, so the query didn't return it. Running again won't help: the watermark has already moved to `09:12:00`. Without a fix, this order never reaches Bronze.

</details>

### Step 9 — Run 3: turn on the overlap window

**Who:** you.

1. Open `nb_s15_setup`. Add a new cell, paste the code below, and run **only this cell**.

```python
spark.sql("""
UPDATE meta.cdc_watermark
SET overlap_minutes = 5
WHERE source_object = 'ecomsphere.orders'
""")

display(spark.sql("SELECT source_object, last_successful_watermark_utc, overlap_minutes FROM meta.cdc_watermark"))
```

**Expected:** `overlap_minutes` = 5. The watermark is still `2026-12-09 09:12:00`.

> [!CAUTION]
> Don't run the first cell again. It sets the watermark back to `1900-01-01` and the overlap back to 0.

2. Predict before you run: the window is now after `09:07:00` and up to `09:12:00`. Which orders fall in it?
3. Select **Run** on `pl_s15_orders_cdc`.

**Expected:** the copy reads **4** rows: orders `1009`, `1010`, `1011`, and `1012`.

4. Run the Step 7 queries again:

```sql
SELECT COUNT(*) AS bronze_rows,
       COUNT(DISTINCT record_hash) AS distinct_versions,
       COUNT(DISTINCT order_id) AS orders
FROM dbo.bronze_orders_s15;

SELECT source_object, last_successful_watermark_utc, overlap_minutes, status
FROM meta.cdc_watermark;
```

**Expected:** `bronze_rows` = 15, `distinct_versions` = 12, `orders` = 12. Order `1012` has arrived.

5. Find the versions that Bronze holds more than once:

```sql
SELECT order_id, last_modified, COUNT(*) AS copies
FROM dbo.bronze_orders_s15
GROUP BY record_hash, order_id, last_modified
HAVING COUNT(*) > 1
ORDER BY order_id;
```

**Expected:** three rows. Orders `1009`, `1010`, and `1011` each have `copies` = 2.

6. Query the latest state, one row per order:

```sql
WITH ranked AS (
    SELECT order_id, total_amount, is_deleted, cdc_op, last_modified,
           ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY last_modified DESC, _ingest_ts DESC) AS rn
    FROM dbo.bronze_orders_s15
)
SELECT order_id, total_amount, is_deleted, cdc_op, last_modified
FROM ranked
WHERE rn = 1
ORDER BY order_id;
```

**Expected:** 12 rows, orders `1001` to `1012`, each with `is_deleted` = 0 and `cdc_op` = `U`. This matches the 12 orders in MySQL.

<details>
<summary><b>Why duplicates are fine here</b></summary>

The overlap re-read three orders that Bronze already had. That is the price of catching `1012`, and it is paid on purpose. The repeats have the same `record_hash`, so you can prove they are copies of the same version, not new changes. Bronze records what arrived. The latest-state query keeps the newest row per order: `ROW_NUMBER()` numbers each order's rows from newest to oldest, and `rn = 1` keeps the first. Silver will store that result in Session 20.

</details>

### Step 10 — Run 4: a soft delete and a hard delete

#### 10a — Database owner: delete two orders

**Who:** the database owner, once, after everyone has finished run 3.

Order `1008` is cancelled the right way, with a soft delete. Order `1002` is removed with `DELETE`, a hard delete.

1. Run:

```sql
UPDATE ecomsphere.orders
SET is_deleted = 1,
    last_modified = '2026-12-09 09:20:00'
WHERE order_id = 1008;

DELETE FROM ecomsphere.orders
WHERE order_id = 1002;

SELECT COUNT(*) AS source_rows,
       SUM(CASE WHEN is_deleted = 0 THEN 1 ELSE 0 END) AS active_orders
FROM ecomsphere.orders;
```

**Expected in MySQL:** `source_rows` = 11, `active_orders` = 10.

#### 10b — You: run and compare active orders

1. Select **Run** on `pl_s15_orders_cdc`.

**Expected:** the copy reads **5** rows: orders `1008`, `1009`, `1010`, `1011`, and `1012`.

2. Run the latest-state query from Step 9 again:

```sql
WITH ranked AS (
    SELECT order_id, total_amount, is_deleted, cdc_op, last_modified,
           ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY last_modified DESC, _ingest_ts DESC) AS rn
    FROM dbo.bronze_orders_s15
)
SELECT order_id, total_amount, is_deleted, cdc_op, last_modified
FROM ranked
WHERE rn = 1
ORDER BY order_id;
```

**Expected:** 12 rows. Look at these two:

| `order_id` | `total_amount` | `is_deleted` | `cdc_op` | `last_modified` |
|---:|---:|---:|---|---|
| 1002 | 250.00 | 0 | U | 2026-12-09 09:01:00 |
| 1008 | 70.00 | 1 | D | 2026-12-09 09:20:00 |

3. Count the active orders in the latest state:

```sql
WITH ranked AS (
    SELECT order_id, is_deleted,
           ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY last_modified DESC, _ingest_ts DESC) AS rn
    FROM dbo.bronze_orders_s15
)
SELECT COUNT(*) AS active_orders
FROM ranked
WHERE rn = 1 AND is_deleted = 0;
```

**Expected:** `active_orders` = 11. MySQL has 10. The extra order is `1002`.

<details>
<summary><b>Why the soft delete arrived and the hard delete didn't</b></summary>

The soft delete changed order `1008` and moved its `last_modified` to `09:20:00`. It was a normal change inside the window, so the copy read it and labelled it `D`. The hard delete removed order `1002` from MySQL. There was no row left to read, so Bronze still shows the last version it received. Counting active orders on both sides is how you catch this. The FAQ lists ways to handle hard deletes.

</details>

### Step 11 — Run 5: rerun safely

**Who:** you.

1. Select **Run** again without any change in MySQL.

**Expected:** the copy reads **1** row, order `1008`. The window is after `09:15:00` and up to `09:20:00`.

2. Run the Step 7 queries again:

```sql
SELECT COUNT(*) AS bronze_rows,
       COUNT(DISTINCT record_hash) AS distinct_versions,
       COUNT(DISTINCT order_id) AS orders
FROM dbo.bronze_orders_s15;

SELECT source_object, last_successful_watermark_utc, overlap_minutes, status
FROM meta.cdc_watermark;
```

**Expected:** `bronze_rows` = 21, `distinct_versions` = 13, `orders` = 12. The watermark stays `2026-12-09 09:20:00`.

3. Run the latest-state query from Step 10 again.

**Expected:** the same 12 rows as in Step 10.

| Run | Overlap | Window (after … up to) | Rows read | Bronze rows | Distinct versions |
|---:|---:|---|---:|---:|---:|
| 1 | 0 | 1900-01-01 … 09:09:00 | 10 | 10 | 10 |
| 2 | 0 | 09:09:00 … 09:12:00 | 1 | 11 | 11 |
| 3 | 5 | 09:07:00 … 09:12:00 | 4 | 15 | 12 |
| 4 | 5 | 09:07:00 … 09:20:00 | 5 | 20 | 13 |
| 5 | 5 | 09:15:00 … 09:20:00 | 1 | 21 | 13 |

Bronze grew from 20 to 21 rows, but the distinct versions and the latest state didn't change. A rerun adds copies, never new facts. That is what makes it safe.

### Start again

1. **MySQL (owner):** run Step 1 again.
2. **Fabric:** open `nb_s15_setup` and run the **first cell** only. The watermark goes back to `1900-01-01` and the overlap to 0.
3. In the `lh_ecomsphere_s15` explorer, delete the table `bronze_orders_s15`. The next pipeline run creates it again.

## Check your understanding

1. Run 3 read four rows, but only one of them was new. Why is that a good trade, and which layer removes the extra rows?
2. Order `1002` was deleted in MySQL but is still active in your latest-state result. Why, and what could the source team change so the pipeline sees it?
3. Some orders reach MySQL up to 20 minutes after their `last_modified` time. Your overlap is 5 minutes. What happens to those orders, and what do you change?

## FAQ

**How big should the overlap be?**  
Bigger than the longest delay between a row's `last_modified` and the moment MySQL saves it. Long transactions and clock differences cause that delay. A bigger overlap means more repeated rows, but it never loses a row. Ask the source team for the longest delay they expect, then add a margin.

**How can a hard delete be caught?**  
There are three common ways. The source team can switch to soft deletes, as today. The pipeline can copy the full list of keys on a schedule and compare it with Bronze. Or a tool can read the database's own change log instead of querying the table. This is called log-based CDC. Session 21 compares the ingestion options in Fabric.

**Why not remove the duplicates in Bronze straight away?**  
Bronze records what arrived, exactly as it arrived. If a number looks wrong later, Bronze is your evidence. Removing duplicates is a cleaning step, and cleaning belongs in Silver (Session 20).

**Why is a new order labelled `U`, not `I` for insert?**  
The query sees only the row as it is now. It can't tell whether the row was created or changed since the last run. `U` means "insert or update". Session 20 treats both the same way: the newest version wins.

**Exam note.** DP-700 asks you to handle duplicate, missing, and late-arriving data. Today an overlap window caught a late order and created duplicates on purpose, and a latest-state query showed they were harmless. You also saw that query-based CDC carries soft deletes but can't see hard deletes.

## References

- [Fabric — Lookup activity](https://learn.microsoft.com/en-us/fabric/data-factory/lookup-activity)
- [Fabric — Notebook activity](https://learn.microsoft.com/en-us/fabric/data-factory/notebook-activity)
- [Fabric — Notebook parameter cells](https://learn.microsoft.com/en-us/fabric/data-engineering/author-execute-notebook)
- [Fabric — Azure Database for MySQL in a Copy activity](https://learn.microsoft.com/en-us/fabric/data-factory/connector-azure-database-for-mysql-copy-activity)
- [Fabric — Lakehouse destination and table actions](https://learn.microsoft.com/en-us/fabric/data-factory/connector-lakehouse-copy-activity)
- [Fabric — Expressions and functions](https://learn.microsoft.com/en-us/fabric/data-factory/expression-language)
- [Fabric — SQL analytics endpoint metadata sync](https://learn.microsoft.com/en-us/fabric/data-engineering/sql-analytics-endpoint-metadata-sync)
- [T-SQL — ROW_NUMBER](https://learn.microsoft.com/en-us/sql/t-sql/functions/row-number-transact-sql)
- [MySQL 8.0 — DATE_SUB](https://dev.mysql.com/doc/refman/8.0/en/date-and-time-functions.html#function_date-sub)
- [MySQL 8.0 — SHA2](https://dev.mysql.com/doc/refman/8.0/en/encryption-functions.html#function_sha2)
- [MySQL 8.0 — CONCAT_WS](https://dev.mysql.com/doc/refman/8.0/en/string-functions.html#function_concat-ws)
