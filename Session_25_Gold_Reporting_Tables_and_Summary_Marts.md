# Session 25 — Gold Reporting Tables and Summary Marts

**60 minutes · Lakehouse · PySpark notebook · Delta tables**

## The join that added money

eComSphere wants one table that shows each customer's sales and reviews. Someone joins the two and adds up the sales.

| Total from | Sales | What happened |
|---|---:|---|
| Sales table | 6,300.00 | Each sale counted once |
| Sales joined to reviews | 9,250.00 | Each sales line was repeated once for every matching review |

The query ran successfully, and the report overstated sales by **2,950.00**. How can you build a report that answers the business question and still matches the sales table?

## The big picture

The Gold sales table holds the detail. A **summary mart** is a reporting table that stores a result people ask for often, such as daily sales. Saving the result makes it easy to reuse. When the detail changes, the mart needs a refresh.

The **grain** tells you what one row represents. Choose it by asking what the report needs to show on each row.

| Data | One row represents | Why it exists |
|---|---|---|
| Sales fact | One order line | Keeps the amount and status of each line |
| Reviews | One review | Keeps each rating |
| Daily sales mart | One date with completed sales | Answers how much we sold that day |
| Customer 360 mart | One customer, including customers with no sales | Puts each customer's sales and review totals in one row |

```mermaid
flowchart LR
    F["Completed sales lines"] --> D["Daily sales mart"]
    F --> C["Customer 360 mart"]
    R["Review ratings"] --> C
    K["Customer list"] --> C
```

Build both marts from the same sales rule. Then apply a late order and a cancellation, refresh the affected dates and customer, and check that both marts agree with the sales fact.

## Session agenda

| Time | Design question | What the exercise shows |
|---|---|---|
| 0–8 min | **What data do we start with?** | [Step 1](#step-1--create-the-gold-tables) · Create sales, customers and reviews. |
| 8–13 min | **Which lines count as a sale?** | [Step 2](#step-2--agree-on-what-a-sale-is) · Two totals from one table. |
| 13–22 min | **How do we store daily sales?** | [Step 3](#step-3--build-the-daily-sales-mart) · Build and check the first mart. |
| 22–28 min | **Why did a join add money?** | [Step 4](#step-4--join-sales-to-reviews-the-wrong-way) · Watch sales multiply. |
| 28–38 min | **How do we join safely?** | [Step 5](#step-5--build-the-customer-360-mart) · Summarize first, then join. |
| 38–53 min | **What happens when sales change?** | [Step 6](#step-6--let-a-late-change-arrive) and [Step 7](#step-7--replace-only-what-changed) · Refresh only the affected rows. |
| 53–60 min | **Do the marts still add up?** | [Step 8](#step-8--reconcile-and-choose) · Reconcile and choose. |

## What you need

- A Fabric workspace on an active Trial or paid capacity, where you can create items.
- Nothing from earlier sessions. Step 1 creates all the data.

Run each numbered **Cell** in the same Lakehouse notebook. Later cells reuse functions defined earlier. If the Spark session stops and you need to restart, run the numbered cells in order from **Cell 01**. Cell 01 resets the lab's source data.

---

## Exercise

### Step 1 — Create the Gold tables

**Work in** · Lakehouse notebook · **Cell 01**, with optional **Cell 01A**

Each **order line** is one entry on an order, such as a keyboard or a mouse. The sales table has one row for each line, with its date, customer, amount and status.

The **customer key** identifies the same customer in all three source tables. Sara is in the customer list and has no orders. Later, you will use her row to check that the customer mart covers the whole list.

| Table | Rows | What you will use |
|---|---:|---|
| `gold.fact_sales_order_item` | 12 | Order, date, customer, amount, and status |
| `gold.dim_customer` | 5 | Each customer's name and city |
| `gold.fact_customer_review` | 5 | Each review's customer and rating |

A **batch** is a group of changes applied in one load. The `batch_id` records which load last wrote a sales line. The starter lines all belong to batch 1.

1. In your workspace, select **+ New item**, then search for and select **Lakehouse**.
2. Name it `lh_ecomsphere_s25`, leave **Lakehouse schemas** selected, and select **Create**.
3. On the ribbon, select **Open notebook → New notebook**.
4. Rename the notebook to `nb_s25_gold_marts`.
5. Add **Cell 01** and run it. It writes the three source tables, replacing any from an earlier try.

**Cell 01 · Create the Gold tables**

```python
from pyspark.sql import functions as F

spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

def save(table, df):
    df.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(table)

save("gold.dim_customer", spark.createDataFrame(
    [(1, "Asha", "Pune"), (2, "Ravi", "Mumbai"), (3, "Meera", "Delhi"),
     (4, "John", "Pune"), (5, "Sara", "Delhi")],
    "customer_key int, full_name string, city string"))

lines = spark.createDataFrame(
    [(1, 1001, "2026-12-01", 1, 500, "Completed"), (2, 1001, "2026-12-01", 1, 300, "Completed"),
     (3, 1002, "2026-12-02", 2, 1200, "Completed"), (4, 1003, "2026-12-03", 3, 300, "Completed"),
     (5, 1003, "2026-12-03", 3, 500, "Completed"), (6, 1004, "2026-12-04", 1, 150, "Completed"),
     (7, 1004, "2026-12-04", 1, 1200, "Completed"), (8, 1005, "2026-12-05", 4, 800, "Completed"),
     (9, 1006, "2026-12-06", 2, 200, "Completed"), (10, 1007, "2026-12-07", 3, 1000, "Completed"),
     (11, 1007, "2026-12-07", 3, 150, "Completed"), (12, 1008, "2026-12-08", 4, 1200, "Cancelled")],
    "order_item_id int, order_id int, order_date string, customer_key int, "
    "sales_amount int, order_status string")

save("gold.fact_sales_order_item", lines
    .withColumn("order_date", F.to_date("order_date"))
    .withColumn("sales_amount", F.col("sales_amount").cast("decimal(14,2)"))
    .withColumn("batch_id", F.lit(1)))

save("gold.fact_customer_review", spark.createDataFrame(
    [(1, 1, 5), (2, 1, 3), (3, 2, 4), (4, 4, 2), (5, 4, 4)],
    "review_id int, customer_key int, rating int"))

display(spark.sql("""SELECT COUNT(*) AS line_count, SUM(sales_amount) AS sales
FROM gold.fact_sales_order_item"""))
```

**Expected:** **12** lines and **7,500.00** across all statuses.

<details>
<summary><b>See the saved rows</b></summary>

**Optional Cell 01A · Inspect the saved rows.** Find the cancelled line, then use the customer list to identify customer 1 and find her two reviews.

```python
display(spark.sql("SELECT * FROM gold.fact_sales_order_item ORDER BY order_item_id DESC LIMIT 5"))
display(spark.sql("SELECT * FROM gold.dim_customer ORDER BY customer_key LIMIT 5"))
display(spark.sql("SELECT * FROM gold.fact_customer_review ORDER BY review_id LIMIT 5"))
```

**Expected:** line 12 is `Cancelled` and worth **1,200.00**. Customer 1, Asha, has ratings 5 and 3.

</details>

### Step 2 — Agree on what a sale is

**Work in** · Notebook · **Cell 02**

Before building either mart, decide which order lines count toward sales. Compare the total from all statuses with the total that uses the business rule. The starter data has one cancelled line, line 12, worth **1,200.00**. The difference between the two totals should be exactly that.

1. Add **Cell 02** and run it.

**Cell 02 · Ask for total sales twice**

```python
display(spark.sql("""
SELECT 'All lines' AS report, SUM(sales_amount) AS sales
FROM gold.fact_sales_order_item
UNION ALL
SELECT 'Completed lines', SUM(sales_amount)
FROM gold.fact_sales_order_item WHERE order_status = 'Completed'"""))
```

**Expected:** **7,500.00** and **6,300.00**. The difference is the cancelled line.

From here on, a **sale** is a completed order line. Both marts use this rule.

### Step 3 — Build the daily sales mart

**Work in** · Notebook · **Cells 03–04**

The report needs a daily total, so group completed lines by `order_date`. On 1 December, order 1001 has two lines worth 500.00 and 300.00. Together they produce **one order, two lines, and 800.00** on the same daily row.

**Cell 03** saves the filter and the grouping as functions. The refresh will reuse them so the definition of daily sales stays consistent.

1. Add **Cell 03** and run it. It builds `gold.mart_daily_sales`.

**Cell 03 · Build the daily sales mart**

```python
def completed_sales():
    return spark.table("gold.fact_sales_order_item").where("order_status = 'Completed'")

def daily_sales(lines):
    return (lines.groupBy("order_date")
        .agg(F.countDistinct("order_id").alias("order_count"),
             F.count("*").alias("line_count"),
             F.sum("sales_amount").cast("decimal(14,2)").alias("sales_amount")))

save("gold.mart_daily_sales", daily_sales(completed_sales()))

display(spark.table("gold.mart_daily_sales").orderBy("order_date"))
```

2. Read the rows. Each date has one order.

**Expected:** **7** rows, from 1 December to 7 December. There is no row for 8 December, because its only line was cancelled.

3. Add **Cell 04** and run it. It checks the grain and the total.

**Cell 04 · Check the grain and the total**

```python
display(spark.sql("""
SELECT COUNT(*) AS mart_rows, COUNT(DISTINCT order_date) AS dates,
       SUM(sales_amount) AS sales
FROM gold.mart_daily_sales"""))
```

**Expected:** **7** rows, **7** dates and **6,300.00**. Equal rows and dates prove one row per date. The total matches the completed sales.

### Step 4 — Join sales to reviews the wrong way

**Work in** · Notebook · **Cell 05**

The report asks for sales and reviews side by side. Try joining the two detail tables on `customer_key` to see what happens when a customer has several rows on both sides.

**Follow one sale.** Asha has four completed order lines and two reviews. The join pairs each of her four lines with both reviews.

| Asha's first sales line | Matched review | Amount after the join |
|---|---|---:|
| Line 1 | Rating 5 | 500.00 |
| Line 1 | Rating 3 | 500.00 |
| **Sum for line 1** | | **1,000.00** |

The same thing happens to her other three lines. Four lines become eight joined rows. This is **join fan-out**, where one row appears more than once because it matches several rows on the other side.

1. Add **Cell 05** and run it. It joins first and adds up afterwards.

**Cell 05 · Join first, then add up**

```python
wide = (completed_sales()
    .join(spark.table("gold.fact_customer_review"), "customer_key", "left"))

display(wide.groupBy("customer_key")
    .agg(F.count("*").alias("joined_rows"), F.sum("sales_amount").alias("sales"))
    .orderBy("customer_key"))

display(wide.agg(F.sum("sales_amount").alias("total_sales")))
```

**Check your result.**

| Customer | Real sales | After the join | Reviews |
|---|---:|---:|---:|
| 1 Asha | 2,150.00 | 4,300.00 | 2 |
| 2 Ravi | 1,400.00 | 1,400.00 | 1 |
| 3 Meera | 1,950.00 | 1,950.00 | 0 |
| 4 John | 800.00 | 1,600.00 | 2 |
| Total | 6,300.00 | 9,250.00 | |

The join now has one row per matching sales-line and review pair, plus one row per unmatched sales line. Asha and John each have two reviews, so their sales contribute the entire overstatement.

### Step 5 — Build the customer 360 mart

**Work in** · Notebook · **Cells 06–07**

A **customer 360** table brings information about one customer into one row. Summarize sales and reviews separately by customer key before joining. Asha then has exactly one sales summary to join to her one review summary.

```mermaid
flowchart LR
    S["Sales lines"] --> S1["Sales per customer"]
    R["Reviews"] --> R1["Reviews per customer"]
    C["Customer list"] --> M["Customer 360"]
    S1 --> M
    R1 --> M
```

Start the left joins from the customer list. That keeps Sara in the result. Her counts and sales are zero. Her average rating and order dates are empty because there is no rating or order date to report.

1. Add **Cell 06** and run it. It summarizes sales and reviews separately, then joins them to the customers.

**Cell 06 · Build the customer 360 mart**

```python
def customer_360():
    orders = completed_sales().groupBy("customer_key").agg(
        F.countDistinct("order_id").alias("order_count"),
        F.sum("sales_amount").alias("sales_amount"),
        F.min("order_date").alias("first_order_date"),
        F.max("order_date").alias("last_order_date"))

    reviews = spark.table("gold.fact_customer_review").groupBy("customer_key").agg(
        F.count("*").alias("review_count"),
        F.round(F.avg("rating"), 1).alias("avg_rating"))

    return (spark.table("gold.dim_customer")
        .join(orders, "customer_key", "left")
        .join(reviews, "customer_key", "left")
        .select("customer_key", "full_name", "city",
            F.coalesce("order_count", F.lit(0)).alias("order_count"),
            F.coalesce("sales_amount", F.lit(0)).cast("decimal(14,2)").alias("sales_amount"),
            "first_order_date", "last_order_date",
            F.coalesce("review_count", F.lit(0)).alias("review_count"),
            "avg_rating"))

save("gold.mart_customer_360", customer_360())

display(spark.table("gold.mart_customer_360").orderBy("customer_key"))
```

2. Find Asha and Sara in the result.

**Expected:** Asha has **2** orders, **2,150.00** and **2** reviews with an average of **4.0**. Sara has **0** orders, **0.00**, **0** reviews and empty dates.

3. Add **Cell 07** and run it. It checks the grain and the total.

**Cell 07 · Check the grain and the total**

```python
display(spark.sql("""
SELECT COUNT(*) AS mart_rows, COUNT(DISTINCT customer_key) AS customers,
       SUM(sales_amount) AS sales, SUM(review_count) AS reviews
FROM gold.mart_customer_360"""))
```

**Expected:** **5** rows, **5** customers, **6,300.00** and **5** reviews. Nothing was multiplied, and nobody was dropped.

### Step 6 — Let a late change arrive

**Work in** · Notebook · **Cells 08–09**

Two things arrive after the marts were built. Both belong to Ravi. Before you run Cell 08, predict which daily rows will change and whether Ravi's order count will rise, fall, or stay the same.

| Change | Date | Effect on sales |
|---|---|---:|
| A new order line, 13, arrives late | 3 December | +800.00 |
| Line 9 is cancelled | 6 December | −200.00 |

Cell 08 applies both changes in batch 2. Its `MERGE` uses the order line ID to update line 9 and insert line 13. The sales fact now has the latest data. The daily mart still holds the result from its last build.

1. Add **Cell 08** and run it. It inserts line 13 and cancels line 9.

**Cell 08 · Apply the late changes**

```python
spark.sql("""
MERGE INTO gold.fact_sales_order_item AS t
USING (
    SELECT 13 AS order_item_id, 1009 AS order_id, DATE'2026-12-03' AS order_date,
           2 AS customer_key, CAST(800 AS DECIMAL(14,2)) AS sales_amount,
           'Completed' AS order_status, 2 AS batch_id
    UNION ALL
    SELECT 9, 1006, DATE'2026-12-06', 2, CAST(200 AS DECIMAL(14,2)), 'Cancelled', 2
) AS s
ON t.order_item_id = s.order_item_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *""")
```

2. Add **Cell 09** and run it. It compares the daily mart with the sales table.

**Cell 09 · Compare the mart with the sales table**

```python
display(spark.sql("""
SELECT 'Sales table' AS source, SUM(sales_amount) AS sales
FROM gold.fact_sales_order_item WHERE order_status = 'Completed'
UNION ALL
SELECT 'Daily mart', SUM(sales_amount) FROM gold.mart_daily_sales"""))
```

**Expected:** the sales table shows **6,900.00**. The daily mart still shows **6,300.00**.

### Step 7 — Replace only what changed

**Work in** · Notebook · **Cells 10–12**

For these two changes, only two daily rows and one customer row need to be refreshed. Batch 2 identifies those dates and that customer. Read their current data to calculate the replacement rows.

```mermaid
flowchart LR
    B["Batch 2 sales lines"] --> D["Affected dates"]
    B --> C["Affected customer"]
    D --> DM["Replace daily rows"]
    C --> CM["Replace customer row"]
```

**`replaceWhere`** is a Delta write option. It replaces the rows covered by a filter in one write. An old row can disappear if the recalculation produces no row for it.

| Mart | Recalculate | From |
|---|---|---|
| Daily sales | 3 and 6 December | All completed lines on those dates |
| Customer 360 | Ravi | All of Ravi's completed lines and reviews |

> [!IMPORTANT]
> Use batch 2 to find **what to refresh**. Use all current data for those dates or customers to decide **what to write**. On 3 December, the existing 800.00 and Ravi's late 800.00 both belong in the fresh total.

1. Add **Cell 10** and run it. It replaces the changed dates in the daily mart.

**Cell 10 · Refresh the changed dates**

```python
BATCH_ID = 2

def changed(column):
    rows = (spark.table("gold.fact_sales_order_item")
        .where(F.col("batch_id") == BATCH_ID).select(column).distinct().collect())
    return sorted(row[0] for row in rows)

def refresh_daily():
    dates = changed("order_date")
    if not dates:
        return
    date_list = ", ".join(f"DATE'{d}'" for d in dates)
    (daily_sales(completed_sales().where(F.col("order_date").isin(dates)))
        .write.mode("overwrite")
        .option("replaceWhere", f"order_date IN ({date_list})")
        .saveAsTable("gold.mart_daily_sales"))

refresh_daily()

display(spark.table("gold.mart_daily_sales").orderBy("order_date"))
```

**Expected:** **6** daily rows. Check the two dates affected by batch 2.

| Date | Before | After |
|---|---|---|
| 3 December | 1 order · 800.00 | 2 orders · 1,600.00 |
| 6 December | 1 order · 200.00 | No row. Its last completed sale was cancelled. |

2. Add **Cell 11** and run it. It replaces Ravi's row in the customer mart.

**Cell 11 · Refresh the changed customer**

```python
def refresh_customers():
    keys = changed("customer_key")
    if not keys:
        return
    (customer_360().where(F.col("customer_key").isin(keys))
        .write.mode("overwrite")
        .option("replaceWhere", f"customer_key IN ({', '.join(map(str, keys))})")
        .saveAsTable("gold.mart_customer_360"))

refresh_customers()

display(spark.table("gold.mart_customer_360").orderBy("customer_key"))
```

**Expected:** Ravi has **2** orders and **2,000.00**, with a last order date of **3 December**. The other four rows are unchanged.

A scheduled job can be retried. **Cell 12** refreshes the same batch again. This checks **idempotency**, meaning a repeat run with the same input leaves the result the same.

3. Add **Cell 12** and run it.

**Cell 12 · Run the refresh again**

```python
refresh_daily()
refresh_customers()

display(spark.sql("""
SELECT 'Daily mart' AS mart, COUNT(*) AS mart_rows, SUM(sales_amount) AS sales
FROM gold.mart_daily_sales
UNION ALL
SELECT 'Customer 360', COUNT(*), SUM(sales_amount) FROM gold.mart_customer_360"""))
```

**Expected:** the daily mart has **6** rows and **6,900.00**. Customer 360 has **5** rows and **6,900.00**. A second run added nothing.

<details>
<summary><b>Why not use MERGE here?</b></summary>

A `MERGE` with only update and insert rules would not remove 6 December, because the new result has no row for that date. Replacing the date removes the old row whether or not a new one takes its place.

</details>

<details>
<summary><b>Where does the list of changes come from in a real pipeline?</b></summary>

This lab uses `batch_id`. A real load can record the changed rows in a control table, or read them from the Delta change data feed. If a line moves to another date or customer, refresh both the old value and the new one.

</details>

### Step 8 — Reconcile and choose

**Work in** · Notebook · **Cell 13**

To **reconcile** is to check that two places give the same numbers. Here, the sales fact is the reference. Compare only completed lines because both marts use that rule.

1. Add **Cell 13** and run it.

**Cell 13 · Reconcile the marts with the sales table**

```python
totals = spark.sql("""
SELECT
  (SELECT SUM(sales_amount) FROM gold.fact_sales_order_item
     WHERE order_status = 'Completed') AS sales_table,
  (SELECT SUM(sales_amount) FROM gold.mart_daily_sales) AS daily_mart,
  (SELECT SUM(sales_amount) FROM gold.mart_customer_360) AS customer_mart""")

display(totals)

row = totals.first()
assert row.sales_table == row.daily_mart == row.customer_mart, "Marts do not match the sales table"
```

**Expected:** **6,900.00** in all three columns, and no error. If a mart differs, the assertion fails the cell. Matching grand totals checks the overall amount. The earlier date, customer, and grain checks help catch rows that a grand total alone could miss.

| You need | Use | Watch for |
|---|---|---|
| Explore detailed sales across different dimensions | Sales fact and dimensions in a **star schema** | Choose the filters, joins, and grouping for each question |
| Read order-line detail with common lookup columns already attached | An order-line **wide table** | Each order line should match at most one row on the joined side |
| Read the same grouped result often | A **summary mart** | Define the grain, plan the refresh, and reconcile the totals |

<details>
<summary><b>Restart the lab</b></summary>

1. Run **Cell 01** to restore the source tables.
2. Run **Cell 03** and **Cell 06** to rebuild both marts from batch 1. For a full replay, run **Cells 01–13** in order.

</details>

## Try these

1. A team wants sales by product and date. What is the grain of that mart?
2. A mart joins sales to shipments, and an order can ship in two parcels. What would you check?
3. A refresh adds only the new lines to a date's old total, then the job is retried. What happens?

## FAQ

<details>
<summary><b>Is a summary mart a second copy of the data?</b></summary>

It is a stored result built from the data. The sales table remains the place where the detail lives.

</details>

<details>
<summary><b>Why does customer 360 join from the customer table?</b></summary>

Starting from sales would drop customers who have not bought anything, such as Sara.

</details>

<details>
<summary><b>Can we always fix a multiplied total with DISTINCT?</b></summary>

No. Two different sales can have the same amount, and `SUM(DISTINCT ...)` would count them once. Summarize each source to the mart's grain before the join.

</details>

**Exam note.** For DP-700, know how to group, aggregate and denormalize data. The quick rule: **state what one row means before you join or sum.**

## References

- [Delta Lake — Selectively overwrite data](https://docs.delta.io/latest/delta-batch.html)
- [Fabric — Lakehouse schemas](https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-schemas)
