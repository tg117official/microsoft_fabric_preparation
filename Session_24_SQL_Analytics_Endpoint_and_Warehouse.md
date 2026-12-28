# Session 24 — SQL Analytics Endpoint and Fabric Warehouse

**60 minutes · Lakehouse · SQL analytics endpoint · Warehouse · T-SQL**

## Two reports, two answers

eComSphere has a sales table in Gold. Two people ask it the same question: **what did we sell in Pune?**

| Who asked | Answer | What their query did |
|---|---:|---|
| Finance | 4,150.00 | Added every order line |
| Operations | 2,950.00 | Left out the cancelled order |

Both queries run without an error. The team needs one agreed definition of a sale, in one place, that SQL users can reach.

## The big picture

First, agree on what counts as a sale. Then use that definition in two ways. An analyst can query the view directly, or the reporting team can load its rows into a Warehouse table on demand.

```mermaid
flowchart LR
    G["Gold tables"] --> V["Shared sales view"]
    V --> Q["SQL or visual report"]
    V --> L["Warehouse load"]
    L --> W["Stored sales table"]
```

| Where you work | What you do there in this lab |
|---|---|
| **Lakehouse notebook** | Use PySpark to create and correct the Gold Delta tables. |
| **Lakehouse SQL analytics endpoint** | Use T-SQL, Microsoft's SQL dialect, to read the Gold tables and create a shared view. The endpoint has read-only access to the table data. |
| **Fabric Warehouse** | Use T-SQL to create, load, and query a separate reporting table. |

The view and the Warehouse table use the same definition of a sale. They can show different totals when the Warehouse copy is waiting for its next load.

## Session agenda

| Time | Design question | What the exercise shows |
|---|---|---|
| 0–8 min | **What data are we asking about?** | [Step 1](#step-1--create-the-gold-tables) · Create a small Gold model. |
| 8–16 min | **Why do two reports disagree?** | [Step 2](#step-2--ask-the-same-question-twice) · Query the tables with T-SQL. |
| 16–24 min | **Where should the definition live?** | [Step 3](#step-3--publish-one-definition) · Create a view, then try to change a row. |
| 24–30 min | **Can we ask without writing SQL?** | [Step 4](#step-4--build-the-same-report-visually) · Use the visual query editor. |
| 30–40 min | **What if we need a stored copy?** | [Step 5](#step-5--copy-the-sales-into-a-warehouse) · Load a Warehouse table, then load it again. |
| 40–50 min | **How do we make the load safe to rerun?** | [Step 6](#step-6--make-the-load-safe-to-rerun) · Use a procedure and a transaction. |
| 50–60 min | **What does each option show after a change?** | [Step 7](#step-7--change-the-source-and-compare) · Compare the view with the copy. |

## What you need

- A Fabric workspace on an active Trial or paid capacity, where you can create items.
- Nothing from earlier sessions. Step 1 creates all the data.

The exercise uses two kinds of code block. A **Cell** runs in a Spark notebook. For each **Query**, check the **Work in** line before running it.

## Exercise

### Step 1 — Create the Gold tables

**Work in** · Lakehouse notebook · **Cell 01**, with optional **Cell 01A**

Each **order line** is one entry on an order, such as a keyboard or a mouse. One order can have several lines. The **fact table** records the amount and status for each line. The **dimension tables** supply details such as the customer's city and the product's category.

The fact stores the customer and product keys. The joins use those keys to find the city and category.

```mermaid
erDiagram
    DIM_CUSTOMER ||--o{ FACT_SALES_ORDER_ITEM : describes
    DIM_PRODUCT ||--o{ FACT_SALES_ORDER_ITEM : describes
```

| Table | One row for each | Rows |
|---|---|---:|
| `gold.fact_sales_order_item` | Order line | 12 |
| `gold.dim_customer` | Customer | 4 |
| `gold.dim_product` | Product | 5 |

1. In your workspace, select **+ New item**, then search for and select **Lakehouse**.
2. Name it `lh_ecomsphere_s24`, leave **Lakehouse schemas** selected, and select **Create**.
3. On the ribbon, select **Open notebook → New notebook**.
4. Rename the notebook to `nb_s24_seed`.
5. Add **Cell 01** and run it. It writes the three Gold tables, replacing any from an earlier try.

**Cell 01 · Create the Gold tables**

```python
from pyspark.sql import functions as F

spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

def save(table, df):
    df.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(table)

save("gold.dim_customer", spark.createDataFrame(
    [(1, "Asha", "Pune"), (2, "Ravi", "Mumbai"), (3, "Meera", "Delhi"), (4, "John", "Pune")],
    "customer_key int, full_name string, city string"))

save("gold.dim_product", spark.createDataFrame(
    [(1, "Mechanical Keyboard", "Computing"), (2, "Wireless Mouse", "Computing"),
     (3, "Headphones", "Audio"), (4, "USB Cable", "Accessories"), (5, "Laptop Stand", "Accessories")],
    "product_key int, product_name string, category string"))

lines = spark.createDataFrame(
    [(1, 1001, "2026-12-01", 1, 1, 500, "Completed"), (2, 1001, "2026-12-01", 1, 2, 300, "Completed"),
     (3, 1002, "2026-12-02", 2, 3, 1200, "Completed"), (4, 1003, "2026-12-03", 3, 4, 300, "Completed"),
     (5, 1003, "2026-12-03", 3, 1, 500, "Completed"), (6, 1004, "2026-12-04", 1, 2, 150, "Completed"),
     (7, 1004, "2026-12-04", 1, 3, 1200, "Completed"), (8, 1005, "2026-12-05", 4, 5, 800, "Completed"),
     (9, 1006, "2026-12-06", 2, 4, 200, "Completed"), (10, 1007, "2026-12-07", 3, 1, 1000, "Completed"),
     (11, 1007, "2026-12-07", 3, 2, 150, "Completed"), (12, 1008, "2026-12-08", 4, 3, 1200, "Cancelled")],
    "order_item_id int, order_id int, order_date string, customer_key int, "
    "product_key int, sales_amount int, order_status string")

save("gold.fact_sales_order_item", lines
    .withColumn("order_date", F.to_date("order_date"))
    .withColumn("sales_amount", F.col("sales_amount").cast("decimal(14,2)")))

display(spark.sql("""SELECT COUNT(*) AS line_count, SUM(sales_amount) AS sales
FROM gold.fact_sales_order_item"""))
```

**Check your result.** Cell 01 returns **12 order lines** and **7,500.00** across all statuses. That gives you a baseline for the reporting checks.

<details>
<summary><b>See the rows in your new Gold tables</b></summary>

**Optional Cell 01A · Inspect the saved rows.** Run this in the same notebook after Cell 01. In the first result, find the cancelled line and use its customer and product keys to look up the city and category in the next two results.

```python
display(spark.sql("SELECT * FROM gold.fact_sales_order_item ORDER BY order_item_id DESC LIMIT 5"))
display(spark.sql("SELECT * FROM gold.dim_customer ORDER BY customer_key LIMIT 5"))
display(spark.sql("SELECT * FROM gold.dim_product ORDER BY product_key LIMIT 5"))
```

**Expected:** the first result starts with order line 12, marked `Cancelled` and worth **1,200.00**. Its customer is John in Pune. Its product is Headphones in Audio.

</details>

### Step 2 — Ask the same question twice

**Work in** · SQL analytics endpoint · **Queries 01–02**

Both queries join sales lines to customers to find the city. **Query 01** sums every line. **Query 02** applies the business rule before summing. Compare the Pune totals to see exactly what the filter changes.

1. In your workspace, open the **SQL analytics endpoint** item named `lh_ecomsphere_s24`.

> [!TIP]
> If the `gold` tables are not listed, select **Refresh** in the Explorer. The endpoint can lag a little behind Spark.

2. On the ribbon, select **New SQL query**.
3. Paste **Query 01** and select **Run**. This is the finance report.

**Query 01 · All order lines by city**

```sql
SELECT c.city, SUM(f.sales_amount) AS sales
FROM gold.fact_sales_order_item AS f
JOIN gold.dim_customer AS c ON f.customer_key = c.customer_key
GROUP BY c.city
ORDER BY c.city;
```

**Expected:** Delhi 1950.00, Mumbai 1400.00, Pune **4150.00**.

4. Replace the text with **Query 02** and run it. This is the operations report.

**Query 02 · Completed order lines by city**

```sql
SELECT c.city, SUM(f.sales_amount) AS sales
FROM gold.fact_sales_order_item AS f
JOIN gold.dim_customer AS c ON f.customer_key = c.customer_key
WHERE f.order_status = 'Completed'
GROUP BY c.city
ORDER BY c.city;
```

**Check your result.**

| City | Query 01 · All lines | Query 02 · Completed lines |
|---|---:|---:|
| Delhi | 1,950.00 | 1,950.00 |
| Mumbai | 1,400.00 | 1,400.00 |
| Pune | **4,150.00** | **2,950.00** |

The Pune difference is **1,200.00**. One line from a cancelled order accounts for the entire gap.

> [!NOTE]
> By default, text and names here are case-sensitive. `'completed'` does not match `'Completed'`.

### Step 3 — Publish one definition

**Work in** · SQL analytics endpoint · **Queries 03–06**

eComSphere agrees to count completed order lines as sales. Put the joins and the status filter into one **view**, a named query that reads its source tables when you use it. Reports can use `gold.vw_sales` without rewriting the rule.

Next, test who can correct a source row. Query 05 attempts the change from the endpoint. Query 06 reads the same line to confirm its status.

1. On the ribbon, select **New SQL query**.
2. Paste **Query 03** and run it. It creates the view with the joins and the filter in one place.

**Query 03 · Create the view**

```sql
CREATE OR ALTER VIEW gold.vw_sales
AS
SELECT f.order_item_id, f.order_date, c.city, p.category, f.sales_amount
FROM gold.fact_sales_order_item AS f
JOIN gold.dim_customer AS c ON f.customer_key = c.customer_key
JOIN gold.dim_product AS p ON f.product_key = p.product_key
WHERE f.order_status = 'Completed';
```

3. Replace the text with **Query 04** and run it.

**Query 04 · Read the view**

```sql
SELECT COUNT(*) AS line_count, SUM(sales_amount) AS sales
FROM gold.vw_sales;
```

**Expected:** `11` lines and `6300.00`. Every report that reads the view now uses the same definition.

4. Replace the text with **Query 05** and run it. It tries to change the cancelled line.

**Query 05 · Try to change a row**

```sql
UPDATE gold.fact_sales_order_item
SET order_status = 'Completed'
WHERE order_item_id = 12;
```

**Expected:** an error. The SQL analytics endpoint does not allow `UPDATE` on Lakehouse tables.

5. Replace the text with **Query 06** and run it.

**Query 06 · Confirm nothing changed**

```sql
SELECT order_item_id, order_status
FROM gold.fact_sales_order_item
WHERE order_item_id = 12;
```

**Expected:** line 12 is still `Cancelled`.

**Design decision:** Spark owns the Lakehouse tables. SQL users read them and define views over them.

<details>
<summary><b>What else can you create on the endpoint?</b></summary>

Views, functions and stored procedures are allowed, because they are saved logic. Creating, altering or dropping tables, and `INSERT`, `UPDATE` and `DELETE`, are not.

</details>

### Step 4 — Build the same report visually

**Work in** · SQL analytics endpoint · **New visual query**

Build another city report using the same view. The **visual query editor** builds the query on a canvas. The view already filters to completed sales, so the only reporting step here is grouping by city and summing the amount.

1. On the ribbon of the SQL analytics endpoint, select **New visual query**.
2. In the Explorer, find `vw_sales` under the `gold` schema, in **Views**.
3. Drag `vw_sales` onto the canvas.
4. On the table’s box, select **+**, then **Group by**.
5. Fill in the fields, then select **OK**.

| Field | Value |
|---|---|
| Group by column | `city` |
| New column name | `sales` |
| Operation | **Sum** |
| Column | `sales_amount` |

**Expected:** Delhi 1950.00, Mumbai 1400.00, Pune 2950.00. The visual query used your view, so it got the agreed numbers.

> [!TIP]
> Select **View query** to see the SQL that your clicks wrote.

### Step 5 — Copy the sales into a Warehouse

**Work in** · Fabric Warehouse · **Queries 07–10**

Suppose the reporting team wants to publish a fresh set of rows at a time it controls. Create a table to hold the published rows, then try a simple load. Running that load twice simulates what can happen when a scheduled job is retried.

1. In your workspace, select **+ New item**, then select **Warehouse**.
2. Name it `wh_ecomsphere_s24` and select **Create**.
3. In the Warehouse Explorer, select **+ Warehouses**.
4. Select the SQL analytics endpoint `lh_ecomsphere_s24` and confirm.

Both items are in the same workspace. The Warehouse can read the view through its three-part name, `lh_ecomsphere_s24.gold.vw_sales`.

| Part | In this lab |
|---|---|
| Item | `lh_ecomsphere_s24` |
| Schema | `gold` |
| Object | `vw_sales` |

Adding the item makes the view available to query. **Query 09** is what writes its rows into the Warehouse table.

5. On the ribbon, select **New SQL query**.
6. Paste **Query 07** and run it. It creates a schema for the report objects.

**Query 07 · Create the schema**

```sql
CREATE SCHEMA rpt;
```

7. Replace the text with **Query 08** and run it. It creates an empty table.

**Query 08 · Create the table**

```sql
DROP TABLE IF EXISTS rpt.sales;

CREATE TABLE rpt.sales
(
    order_item_id int NOT NULL,
    order_date date NOT NULL,
    city varchar(50) NOT NULL,
    category varchar(50) NOT NULL,
    sales_amount decimal(14,2) NOT NULL
);
```

8. Replace the text with **Query 09** and run it. It is the simplest possible load.

**Query 09 · Load by inserting**

```sql
INSERT INTO rpt.sales (order_item_id, order_date, city, category, sales_amount)
SELECT order_item_id, order_date, city, category, sales_amount
FROM lh_ecomsphere_s24.gold.vw_sales;
```

9. Select **Run** again, as a retry or a second schedule would.
10. Replace the text with **Query 10** and run it.

**Query 10 · Check the copy**

```sql
SELECT COUNT(*) AS line_count, SUM(sales_amount) AS sales
FROM rpt.sales;
```

**Expected:** `22` lines and `12600.00`. Every sale is there twice.

Both inserts succeed. Each appends the same 11 lines, so the report would overstate sales by 6,300.00. The row count and total expose the problem.

### Step 6 — Make the load safe to rerun

**Work in** · Fabric Warehouse · **Queries 11–13**

A **stored procedure** gives the load a name you can run again. Each run replaces the table's rows with the current result of the view. With an unchanged source, repeated runs produce the same result.

A **transaction** keeps the delete and insert together. **Commit** saves both changes. **Rollback** undoes the changes inside the transaction.

```mermaid
flowchart LR
    D["Delete old rows"] --> I["Insert from view"]
    I --> C["Commit replacement"]
    D --> R["Roll back demo"]
    R --> O["Keep previous rows"]
```

1. On the ribbon, select **New SQL query**.
2. Paste **Query 11** and run it. It creates the procedure and loads nothing yet.

**Query 11 · Create the load procedure**

```sql
CREATE OR ALTER PROCEDURE rpt.load_sales
AS
BEGIN
    BEGIN TRANSACTION;

    DELETE FROM rpt.sales;

    INSERT INTO rpt.sales (order_item_id, order_date, city, category, sales_amount)
    SELECT order_item_id, order_date, city, category, sales_amount
    FROM lh_ecomsphere_s24.gold.vw_sales;

    COMMIT TRANSACTION;
END;
```

3. Replace the text with **Query 12** and run it. It runs the procedure twice, then counts.

**Query 12 · Load twice**

```sql
EXEC rpt.load_sales;
EXEC rpt.load_sales;

SELECT COUNT(*) AS line_count, SUM(sales_amount) AS sales
FROM rpt.sales;
```

**Expected:** `11` lines and `6300.00`. The duplicates are gone, and a second run changed no totals.

**Why Query 13 matters.** You will see zero rows inside your unfinished transaction, then cancel the delete. The second count proves the published rows are still there.

4. Replace the text with **Query 13**.
5. Run the whole query at once.

**Query 13 · Undo an unfinished change**

```sql
BEGIN TRANSACTION;
DELETE FROM rpt.sales;
SELECT COUNT(*) AS rows_inside FROM rpt.sales;
ROLLBACK TRANSACTION;

SELECT COUNT(*) AS rows_after FROM rpt.sales;
```

**Expected:** `rows_inside` is `0` and `rows_after` is `11`. `ROLLBACK` removed the unfinished change.

<details>
<summary><b>What happens if the insert fails inside the procedure?</b></summary>

In Fabric Warehouse, when a statement in a transaction fails, the whole transaction is rolled back. The delete is undone too, so the old copy stays.

</details>

> [!NOTE]
> A full delete and insert is fine for 11 rows. For a large table, load only the changed rows.

### Step 7 — Change the source and compare

**Work in** · Lakehouse notebook for **Cell 02**, then Fabric Warehouse for **Queries 14–15**

The cancelled Pune line should count as a sale. In Spark, correct the line you inspected in Query 06. Then compare what each reporting option shows before and after the Warehouse reload.

1. Open the notebook `nb_s24_seed`.
2. Add **Cell 02** and run it **once**.

**Cell 02 · Correct the order status**

```python
spark.sql("""UPDATE gold.fact_sales_order_item
SET order_status = 'Completed' WHERE order_item_id = 12""")
```

3. Open the Warehouse `wh_ecomsphere_s24`.
4. Select **New SQL query**.
5. Paste **Query 14** and run it. It reads the view and the copy side by side.

**Query 14 · Compare the view and the copy**

```sql
SELECT 'View' AS source, COUNT(*) AS line_count, SUM(sales_amount) AS sales
FROM lh_ecomsphere_s24.gold.vw_sales
UNION ALL
SELECT 'Copy', COUNT(*), SUM(sales_amount)
FROM rpt.sales;
```

**Expected after the correction reaches the endpoint.**

| Report source | Lines | Sales |
|---|---:|---:|
| View | 12 | 7,500.00 |
| Warehouse copy | 11 | 6,300.00 |

> [!TIP]
> If the view still shows 11 lines, wait a few seconds, refresh the SQL analytics endpoint and run the query again.

6. Replace the text with **Query 15** and run it.

**Query 15 · Reload and compare**

```sql
EXEC rpt.load_sales;

SELECT 'View' AS source, COUNT(*) AS line_count, SUM(sales_amount) AS sales
FROM lh_ecomsphere_s24.gold.vw_sales
UNION ALL
SELECT 'Copy', COUNT(*), SUM(sales_amount)
FROM rpt.sales;
```

**Expected after the reload.** Both sources show **12 lines** and **7,500.00**. The view reads the corrected line through the endpoint. The Warehouse copy includes it once the load runs successfully.

### Choose where your SQL goes

| You need | Use |
|---|---|
| SQL users to read Lakehouse tables | SQL analytics endpoint |
| One definition that follows the current data | View |
| A stored copy that changes only when a load runs | Warehouse table and load procedure |
| To build and change tables with T-SQL | Warehouse |
| To build and change tables with PySpark | Lakehouse and notebook |

Start with a view. Add a stored copy only when a team has a reason, because a copy needs a load, a check and an owner.

<details>
<summary><b>Restart the lab</b></summary>

1. In the notebook, run **Cell 01**. It restores the 12 original rows.
2. In the Warehouse, run this query. It removes the procedure, the table and the schema.

**Query 16 · Reset the Warehouse**

```sql
DROP PROCEDURE IF EXISTS rpt.load_sales;
DROP TABLE IF EXISTS rpt.sales;
DROP SCHEMA IF EXISTS rpt;
```

The view stays in the SQL analytics endpoint. Query 03 replaces it safely.

</details>

## Try these

1. A team wants to fix a wrong city with T-SQL in the Lakehouse endpoint. What would you tell them?
2. Month-end numbers must not change after they are published. Is a view enough?
3. A load has `DELETE` and `INSERT` with no transaction, and the insert fails. What do readers see?

## FAQ

<details>
<summary><b>Is the SQL analytics endpoint a second copy of the data?</b></summary>

No. It reads the same Delta tables that Spark writes.

</details>

<details>
<summary><b>Can a Warehouse use MERGE?</b></summary>

Yes. `MERGE` is supported in Fabric Warehouse. This lab reloads the whole table, because it is small and easy to check.

</details>

<details>
<summary><b>Why not always store a copy?</b></summary>

A copy can fall behind its source, as you saw. A view has no load to fail.

</details>

<details>
<summary><b>Can two loads run at the same time?</b></summary>

They can conflict. Fabric Warehouse lets the first commit win and fails the other. Schedule one writer, and retry a failed run.

</details>

**Exam note.** For DP-600, know how to use views and stored procedures, and how to query with SQL and the visual query editor. The quick rule: **the SQL analytics endpoint reads Lakehouse tables; a Warehouse also writes with T-SQL.**

## References

- [Fabric — Lakehouse SQL analytics endpoint](https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-sql-analytics-endpoint)
- [Fabric — Query the warehouse](https://learn.microsoft.com/en-us/fabric/data-warehouse/query-warehouse)
- [Fabric — Visual query editor](https://learn.microsoft.com/en-us/fabric/data-warehouse/visual-query-editor)
- [Fabric — Transactions in Warehouse](https://learn.microsoft.com/en-us/fabric/data-warehouse/transactions)
- [Fabric — T-SQL surface area](https://learn.microsoft.com/en-us/fabric/data-warehouse/tsql-surface-area)
