# Session 14 — Incremental MySQL Loads with Watermarks

**60 minutes · Azure Database for MySQL · Fabric pipeline · Lakehouse · Notebook · Copy job**

In Session 13 the pipeline copied all 10 orders on every run, even when only one order changed. That's fine for 10 rows. It isn't fine for 10 million. Today you build a pipeline that copies only the orders that changed since the last successful run. You start with the simplest fix, see where it breaks, and then build the production version.

**By the end** your pipeline reads 10 rows, then 2, then 0. It remembers where it stopped and never misses or repeats a change.

| Time | What you do | Section |
|---|---|---|
| 0–5 min | See why a full reload doesn't scale | [Three ways to load changes](#three-ways-to-load-changes) |
| 5–15 min | Reset the source and create the Lakehouse objects | [Steps 1–2](#step-1--reset-the-source) |
| 15–23 min | Try a hard-coded date filter and watch it fail | [Step 3](#step-3--try-a-hard-coded-date-filter) |
| 23–40 min | Build the watermark pipeline | [Steps 4–7](#step-4--create-the-watermark-update-notebook) |
| 40–50 min | Run it three times: 10, 2, and 0 rows | [Steps 8–10](#step-8--run-1-the-first-load) |
| 50–55 min | Compare with Copy job's built-in incremental mode | [Step 11](#step-11--compare-with-copy-job) |
| 55–60 min | Recall questions and FAQ | [Check your understanding](#check-your-understanding) |

## Three ways to load changes

A **full load** reads the whole source table on every run. An **incremental load** reads only the rows that changed. To find those rows, the source needs a column that changes whenever a row changes. In `ecomsphere.orders` that column is `last_modified`.

| Approach | How it picks rows | What goes wrong |
|---|---|---|
| 1. Full reload (Session 13) | Every row, every time | The work grows with the table, not with the changes |
| 2. Hard-coded date filter | `WHERE last_modified > '<a date you type>'` | Someone must change the date before every run. Forget once, and rows are loaded twice or skipped. |
| 3. Watermark | `WHERE last_modified > <stored watermark>` | Nothing in today's scope. Session 15 adds late changes and deletes. |

A **watermark** is the latest `last_modified` value that the pipeline has already copied. The pipeline stores it in a table. Each run reads the rows after it, then moves it forward.

## What you need

| Item | Value in this lesson | Where you get it |
|---|---|---|
| Fabric workspace | A workspace on an active Trial or paid capacity | Your own workspace, or the class workspace |
| MySQL server | The full host name, such as `<server-name>.mysql.database.azure.com` | The database owner. Session 13, Appendix A, shows how to create your own. |
| Copy login | `fabric_reader_s13` and its password, with `SELECT` on `ecomsphere.orders` | The database owner. Step 1 creates it on a new server. |
| MySQL connection in Fabric | The **Azure Database for MySQL** connection from Session 13 | Reuse it. To create it again, follow Session 13, Step 4. |

| Role | What they do today |
|---|---|
| **Database owner** | Resets the `orders` table, then changes and adds orders between your runs |
| **Copy login** | Reads `ecomsphere.orders` for Fabric. It can't change data. |

---

## Exercise

### Step 1 — Reset the source

**Who:** the database owner, once for the whole class.

The owner signs in as the admin user and puts `orders` back to its Session 13 starting state: 10 orders, with order `1003` at 450.00.

```sql
DROP TABLE IF EXISTS ecomsphere.orders;
```

Then the owner runs the Session 13 seed script again:

```sql
CREATE DATABASE IF NOT EXISTS ecomsphere;
USE ecomsphere;

CREATE TABLE orders (
    order_id INT NOT NULL PRIMARY KEY,
    customer_id INT NOT NULL,
    order_status VARCHAR(20) NOT NULL,
    total_amount DECIMAL(12,2) NOT NULL,
    last_modified DATETIME NOT NULL
        DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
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

SELECT COUNT(*) AS source_rows FROM orders;
SELECT order_id, total_amount, last_modified FROM orders WHERE order_id = 1003;
```

**Expected in MySQL:** `source_rows` = 10. Order `1003` shows `450.00` and `2026-12-09 09:02:00`.

The copy login keeps its grant when the table is dropped and created again. On a **new** server, the owner also creates the login, as in Session 13:

```sql
CREATE USER 'fabric_reader_s13'@'%' IDENTIFIED BY RANDOM PASSWORD REQUIRE SSL;
GRANT SELECT ON ecomsphere.orders TO 'fabric_reader_s13'@'%';
SHOW GRANTS FOR 'fabric_reader_s13'@'%';
```

The generated password appears once in the result. The owner sends it to each learner privately.

### Step 2 — Create the Lakehouse and the watermark table

**Who:** you.

1. In your workspace, select **+ New item → Lakehouse**. Name it `lh_ecomsphere_s14`. Leave **Lakehouse schemas** selected. Select **Create**.
2. In the Lakehouse ribbon, select **Open notebook → New notebook**. Rename the notebook `nb_s14_setup`.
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
    last_successful_run_id        STRING,
    last_successful_run_utc       TIMESTAMP,
    status                        STRING
) USING DELTA
""")

spark.sql("DELETE FROM meta.cdc_watermark WHERE source_object = 'ecomsphere.orders'")
spark.sql("""
INSERT INTO meta.cdc_watermark VALUES
    ('mysql_ecomsphere', 'ecomsphere.orders', 'last_modified',
     TIMESTAMP '1900-01-01 00:00:00', NULL, NULL, 'READY')
""")

display(spark.sql("SELECT * FROM meta.cdc_watermark"))
```

**Expected:** one row for `ecomsphere.orders` with `last_successful_watermark_utc` = `1900-01-01 00:00:00` and status `READY`.

What the code does:

- The first line makes Spark read and write times in UTC. The watermark is stored in one time zone, so every run compares like with like. Today's source times are treated as UTC.
- `meta` is a separate schema for control tables. Data tables stay in `dbo`.
- The start value `1900-01-01` is older than any order, so the first run copies everything.
- The delete-then-insert pair makes the cell safe to run again. Running it twice still leaves one row. This is also your reset for the watermark.

### Step 3 — Try a hard-coded date filter

This is approach 2. It looks like it works. Run it twice to see why it doesn't.

1. Create a pipeline named `pl_s14_orders_hardcoded`. Add a **Copy activity** named `copy_orders_hardcoded`.
2. **Source:** select the MySQL connection. Under **Use query**, select **Query** and enter:

```sql
SELECT order_id, customer_id, order_status, total_amount, last_modified
FROM ecomsphere.orders
WHERE last_modified > '2026-12-09 09:05:00'
```

3. **Destination:** Lakehouse `lh_ecomsphere_s14`, **Root folder → Tables**, **New** table `dbo.scratch_orders_hardcoded_s14`, **Table action → Append**.
4. Select **Save**, then **Run**. When it finishes, select **Run** again.

**Expected:** each run reads **4** rows: orders `1007`–`1010`.

Open the SQL analytics endpoint of `lh_ecomsphere_s14` and check the scratch table:

```sql
SELECT order_id, COUNT(*) AS copies
FROM dbo.scratch_orders_hardcoded_s14
GROUP BY order_id
ORDER BY order_id;
```

**Expected:** four orders, each with `copies` = 2. The table has 8 rows for 4 orders.

Nothing changed in MySQL, yet the second run loaded the same rows again. The date didn't move, because nobody moved it. A person could edit the date before each run, but one mistake duplicates rows, and a date set too late skips them. The pipeline needs to remember where it stopped. That is the watermark's job.

### Step 4 — Create the watermark update notebook

The watermark must move forward **only after** the copy succeeds. A notebook does that job at the end of the pipeline.

1. Create a new notebook from `lh_ecomsphere_s14` and name it `nb_s14_update_watermark`.
2. Paste this into the first cell:

```python
new_watermark = "1900-01-01 00:00:00"
run_id = "manual"
source_object = "ecomsphere.orders"
```

3. On that cell's toolbar, select **...** (More commands) → **Toggle parameter cell**. The cell is now marked **Parameters**. When the pipeline runs this notebook, it replaces these three values.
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

Don't run this notebook by hand. The pipeline runs it in Step 7.

### Step 5 — Read the old and new watermarks

Create a pipeline named `pl_s14_orders_incremental`. It has four activities:

```mermaid
flowchart LR
    A["lkp_old_watermark<br/>Where did we stop?"] --> C["copy_orders_incremental<br/>Rows between the two"]
    B["lkp_new_watermark<br/>Where does MySQL end now?"] --> C
    C -->|On success| D["run_update_watermark<br/>Move the watermark"]
```

A **Lookup activity** runs a query and returns its result to the pipeline. Later activities can use that result.

**Lookup 1 — the old watermark**

1. From **Activities**, add a **Lookup** activity. Name it `lkp_old_watermark`.
2. On **Settings**, select the connection for `lh_ecomsphere_s14`. Choose **Tables** and the table `meta.cdc_watermark`.
3. Keep **First row only** selected.

**Lookup 2 — the new watermark (upper bound)**

1. Add a second **Lookup** activity. Name it `lkp_new_watermark`.
2. On **Settings**, select the MySQL connection. Under **Use query**, select **Query** and enter:

```sql
SELECT DATE_FORMAT(MAX(last_modified), '%Y-%m-%d %H:%i:%s') AS new_watermark
FROM ecomsphere.orders
```

3. Keep **First row only** selected.

This value is the **upper bound**: the newest change in MySQL when the run starts. The copy reads only up to this point. A row that changes while the copy is running gets a later `last_modified`, so the next run picks it up. Session 15 covers the rare row that MySQL saves late.

### Step 6 — Copy only the changed rows

1. Add a **Copy activity** named `copy_orders_incremental`.
2. Connect both Lookups to it: drag the **On success** handle from each Lookup onto the Copy activity.
3. **Source:** select the MySQL connection. Under **Use query**, select **Query**. Select **Add dynamic content** and paste:

```text
SELECT order_id, customer_id, order_status, total_amount, last_modified
FROM ecomsphere.orders
WHERE last_modified > '@{formatDateTime(activity('lkp_old_watermark').output.firstRow.last_successful_watermark_utc, 'yyyy-MM-dd HH:mm:ss')}'
  AND last_modified <= '@{activity('lkp_new_watermark').output.firstRow.new_watermark}'
```

Each `@{...}` part is a **pipeline expression**. Fabric replaces it with a value before it sends the query to MySQL. `activity('name').output.firstRow` is the row that a Lookup returned. `formatDateTime` turns the stored watermark into the `yyyy-MM-dd HH:mm:ss` text that MySQL expects.

The window is **after** the old watermark and **up to and including** the new one. The row at the old watermark was copied last time, so `>` skips it. The row at the new watermark is copied now, so `<=` includes it.

4. Under **Advanced → Additional columns**, add three columns:

| Name | Value | What it records |
|---|---|---|
| `_ingest_ts` | `@utcNow()` | When Fabric wrote the row |
| `pipeline_run_id` | `@pipeline().RunId` | Which pipeline run loaded the row |
| `cdc_extracted_at` | `@pipeline().TriggerTime` | When this run started extracting changes |

These are **lineage columns**. When someone asks where a Bronze row came from, these columns answer.

5. **Destination:** Lakehouse `lh_ecomsphere_s14`, **Root folder → Tables**, **New** table `dbo.bronze_orders_s14`, **Table action → Append**.

Use **Append**, not Overwrite. Each run adds only the changed rows. Overwrite would delete everything that earlier runs loaded.

6. **Mapping:** select **Import schemas**. Check that the five source columns and the three lineage columns all appear.

### Step 7 — Move the watermark last

1. Add a **Notebook** activity named `run_update_watermark`.
2. Drag the **On success** handle from `copy_orders_incremental` onto it.
3. On **Settings**, select the notebook `nb_s14_update_watermark`.
4. Under **Base parameters**, add two parameters of type **String**:

| Name | Value |
|---|---|
| `new_watermark` | `@activity('lkp_new_watermark').output.firstRow.new_watermark` |
| `run_id` | `@pipeline().RunId` |

The names must match the variables in the notebook's parameter cell exactly.

Because of the **On success** link, the notebook runs only when the copy succeeds. If the copy fails, the watermark stays where it was, and the next run reads the same window again.

Select **Save**.

### Step 8 — Run 1: the first load

Select **Run**. When the run finishes, open the details of `copy_orders_incremental` in the **Output** tab.

**Expected:** all four activities succeed. The copy reads **10** rows and writes **10**.

In the SQL analytics endpoint, run:

```sql
SELECT COUNT(*) AS bronze_rows
FROM dbo.bronze_orders_s14;

SELECT source_object, last_successful_watermark_utc, status
FROM meta.cdc_watermark;
```

If a new table doesn't appear, select **Refresh** in the **Explorer** toolbar.

**Expected:** `bronze_rows` = 10. The watermark is `2026-12-09 09:09:00`, the `last_modified` of order `1010`, with status `SUCCEEDED`.

### Step 9 — Run 2: one update and one new order

**Who:** the database owner, once, after everyone has finished run 1.

```sql
UPDATE ecomsphere.orders
SET total_amount = 475.00,
    last_modified = '2026-12-09 10:30:00'
WHERE order_id = 1003;

INSERT INTO ecomsphere.orders (order_id, customer_id, order_status, total_amount, last_modified)
VALUES (1011, 209, 'PLACED', 310.00, '2026-12-09 10:45:00');

SELECT COUNT(*) AS source_rows FROM ecomsphere.orders;
```

**Expected in MySQL:** `source_rows` = 11.

Predict before you run: how many rows will the copy read? Then select **Run** on `pl_s14_orders_incremental`.

**Expected:** the copy reads **2** rows and writes **2**.

```sql
SELECT order_id, total_amount, last_modified, pipeline_run_id
FROM dbo.bronze_orders_s14
WHERE order_id IN (1003, 1011)
ORDER BY order_id, last_modified;
```

**Expected:**

| `order_id` | `total_amount` | `last_modified` | `pipeline_run_id` |
|---:|---:|---|---|
| 1003 | 450.00 | 2026-12-09 09:02:00 | Run 1 |
| 1003 | 475.00 | 2026-12-09 10:30:00 | Run 2 |
| 1011 | 310.00 | 2026-12-09 10:45:00 | Run 2 |

`bronze_rows` is now 12, and the watermark is `2026-12-09 10:45:00`.

Order `1003` now has two rows in Bronze. That is correct. Bronze records every version it received. Silver will pick the latest version of each order in a later session. The lineage columns show which run brought each version.

If your run 1 happened after the owner's change, run 1 read 11 rows and run 2 reads 0. The watermark still did its job: no row was missed and none was copied twice.

### Step 10 — Run 3: nothing changed

Select **Run** again without any change in MySQL.

**Expected:** the copy reads **0** rows. `bronze_rows` stays 12. The watermark stays `2026-12-09 10:45:00`.

| Run | Old watermark | New watermark | Rows read | Bronze rows |
|---:|---|---|---:|---:|
| 1 | 1900-01-01 00:00:00 | 2026-12-09 09:09:00 | 10 | 10 |
| 2 | 2026-12-09 09:09:00 | 2026-12-09 10:45:00 | 2 | 12 |
| 3 | 2026-12-09 10:45:00 | 2026-12-09 10:45:00 | 0 | 12 |

Compare this with Step 3. Running the same pipeline again doesn't duplicate rows, because the window moves forward after every successful run.

### Step 11 — Compare with Copy job

A **Copy job** is a Fabric item that copies data without building a pipeline. Its **Incremental copy** mode keeps the watermark for you.

1. In your workspace, select **+ New item → Copy job**. Name it `cj_s14_orders`.
2. Choose the MySQL connection as the source and select the `orders` table.
3. Choose `lh_ecomsphere_s14` as the destination, with a new table `bronze_orders_cj_s14`.
4. Choose **Incremental copy**. Set **Incremental column** to `last_modified`. Keep the update method **Append**.
5. Select **Save + Run**.

**Expected:** the first run copies all **11** rows. A Copy job always starts with a full load.

The database owner then changes one more order:

```sql
UPDATE ecomsphere.orders
SET order_status = 'SHIPPED',
    last_modified = '2026-12-09 11:00:00'
WHERE order_id = 1005;
```

Select **Run** on the Copy job. **Expected:** it copies **1** row.

| | Watermark pipeline (Steps 4–10) | Copy job |
|---|---|---|
| Where the watermark lives | Your table, `meta.cdc_watermark`, which you can query | Inside the Copy job |
| Upper bound and window | You choose them | Managed for you |
| Lineage columns | You add them | Not added in this demo |
| Extra steps, such as checks before moving the watermark | Yes, add activities | No |
| Setup time | About 15 minutes | About 3 minutes |

Use a Copy job when a plain incremental copy is enough. Build the pipeline when you need control: your own watermark table, lineage columns, or checks before the watermark moves. The eComSphere project needs that control. Session 16 builds on this pipeline to load all 12 MySQL tables.

### Start again

1. **MySQL (owner):** run Step 1 again.
2. **Fabric:** run `nb_s14_setup` again to set the watermark back to `1900-01-01`.
3. In the `lh_ecomsphere_s14` explorer, delete the tables `bronze_orders_s14`, `scratch_orders_hardcoded_s14`, and `bronze_orders_cj_s14`. The next pipeline runs create them again.
4. To reset the Copy job, delete `cj_s14_orders` and create it again.

## Check your understanding

1. Why does the notebook that moves the watermark run **after** the copy, and only **on success**?
2. Order `1003` has two rows in `bronze_orders_s14`. Is that an error? Which row should a report use, and which layer will choose it?
3. Your source table has no column that changes when a row changes. Which of today's approaches can you still use, and what does it cost?

## FAQ

**Why not use the pipeline's start time as the upper bound?**  
The Fabric clock and the MySQL clock can differ. If the MySQL clock runs behind, a row saved just after the copy can carry a time earlier than the upper bound. The next run starts after that bound, so the row is skipped. `MAX(last_modified)` comes from the data itself, so the bound always matches what MySQL has saved.

**What happens when a row is deleted in MySQL?**  
Nothing reaches Bronze. A deleted row no longer exists, so no `last_modified` query can find it. Session 15 adds a soft-delete flag to carry deletes.

**Can a change be missed if MySQL saves it late?**  
Yes, in rare cases. A long transaction can save a row with an older `last_modified` after the watermark has passed that time. Session 15 handles this by reading a small window again on every run. This is called an **overlap window**.

**Exam note.** DP-700 asks you to design and implement full and incremental loads. Today you built an incremental load with a stored watermark, and you saw that a Copy job can manage the watermark for you. DP-700 also lists parameters and dynamic expressions, which you used to build the copy query.

## References

- [Fabric — Lookup activity](https://learn.microsoft.com/en-us/fabric/data-factory/lookup-activity)
- [Fabric — Notebook activity](https://learn.microsoft.com/en-us/fabric/data-factory/notebook-activity)
- [Fabric — Notebook parameter cells](https://learn.microsoft.com/en-us/fabric/data-engineering/author-execute-notebook)
- [Fabric — Azure Database for MySQL in a Copy activity](https://learn.microsoft.com/en-us/fabric/data-factory/connector-azure-database-for-mysql-copy-activity)
- [Fabric — Lakehouse destination and table actions](https://learn.microsoft.com/en-us/fabric/data-factory/connector-lakehouse-copy-activity)
- [Fabric — Expressions and functions](https://learn.microsoft.com/en-us/fabric/data-factory/expression-language)
- [Fabric — What is Copy job?](https://learn.microsoft.com/en-us/fabric/data-factory/what-is-copy-job)
- [Fabric — Incremental copy in Copy job](https://learn.microsoft.com/en-us/fabric/data-factory/incremental-copy-job)
- [Fabric — Lakehouse schemas](https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-schemas)
- [Fabric — SQL analytics endpoint metadata sync](https://learn.microsoft.com/en-us/fabric/data-engineering/sql-analytics-endpoint-metadata-sync)
