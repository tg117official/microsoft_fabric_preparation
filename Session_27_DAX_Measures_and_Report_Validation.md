# Session 27 — DAX Measures and Report Validation

**60 minutes · Lakehouse · Semantic model · DAX · Power BI report**

## Two answers for one average

An eComSphere manager asks for the average order value. Two people build it from the same sales table and get different numbers.

| Who | Average order value | What was averaged |
|---|---:|---|
| Analyst A | 572.73 | 11 sales lines |
| Analyst B | 900.00 | 7 orders |

The gap is **327.27**. An order can have several lines, and Analyst A averaged lines. How do you write the measure so it answers for orders, in every city, and prove it against the table?

## The big picture

A **measure** is a named calculation saved in a semantic model. It is written in **DAX**, the formula language of Power BI. A measure is calculated again for every row of a visual, using only the data that row allows. That limit is the row's **filter context**.

The sales table and the report use different **grains**, which means what one row stands for.

| Data | One row represents | Why it exists |
|---|---|---|
| Sales table | One product on an order (an order line) | Holds the amounts |
| Order | All lines with the same order number | What the manager asks about |
| Report row | One city or one category | What the reader compares |

```mermaid
flowchart LR
    R["Report row: Pune"] --> F["Filter: Pune lines only"]
    F --> M["Measure calculates"]
    M --> V["Pune value"]
```

You build the measures one at a time, watch two of them go wrong, and then check the report against the table.

## Session agenda

| Time | Design question | What the exercise shows |
|---|---|---|
| 0–8 min | **What data do we start with?** | [Step 1](#step-1--create-the-gold-tables) · Create a small star. |
| 8–17 min | **How do the tables connect?** | [Step 2](#step-2--create-the-model) · Build the model. |
| 17–25 min | **Why not drag the amount column?** | [Step 3](#step-3--replace-the-dragged-column) · A cancelled line is counted. |
| 25–37 min | **Average of what?** | [Step 4](#step-4--calculate-the-average-order-value) · Lines against orders. |
| 37–46 min | **What share does each city have?** | [Step 5](#step-5--show-each-citys-share) · Change the filter on purpose. |
| 46–50 min | **Why does a total not add up?** | [Step 6](#step-6--read-the-orders-by-category) · Orders by category. |
| 50–60 min | **Can we trust the report?** | [Step 7](#step-7--check-the-model-against-the-table) · DAX query and SQL. |

## What you need

- A Fabric workspace on an active Trial or paid capacity. Don't use **My workspace**, which does not support Direct Lake models.
- Permission to create a semantic model and a report, and write permission on the model. The workspace must allow editing data models in the browser. Ask your workspace admin if **New semantic model** or **Write DAX queries** is missing.

A **Cell** runs in a Spark notebook. A **Measure** is pasted into the model. A **Query** runs against the model.

---

## Exercise

### Step 1 — Create the Gold tables

**Work in** · Lakehouse notebook · **Cell 01**, with optional **Cell 01A**

The sales table has one row for each order line. Each line has an order number, a customer key, a product key, an amount, and a status. Two **dimension tables** hold the city and the category behind the keys.

| Table | Rows | What you will use |
|---|---:|---|
| `gold.fact_sales_order_item` | 12 | Order number, amount, status, and two keys |
| `gold.dim_customer` | 4 | Each customer's city |
| `gold.dim_product` | 5 | Each product's category |

Line 12 is cancelled. It tests whether a calculation leaves cancelled sales out.

1. In your workspace, select **+ New item**, then search for and select **Lakehouse**.
2. Name it `lh_ecomsphere_s27`, leave **Lakehouse schemas** selected, and select **Create**.
3. On the ribbon, select **Open notebook → New notebook**.
4. Rename the notebook to `nb_s27_checks`.
5. Add **Cell 01** and run it. It writes the three tables, replacing any from an earlier try.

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
    [(1, 101, 1, 1, 500, "Completed"), (2, 101, 1, 2, 300, "Completed"),
     (3, 103, 2, 3, 1200, "Completed"), (4, 105, 3, 4, 300, "Completed"),
     (5, 105, 3, 1, 500, "Completed"), (6, 102, 1, 2, 150, "Completed"),
     (7, 102, 1, 3, 1200, "Completed"), (8, 107, 4, 5, 800, "Completed"),
     (9, 104, 2, 4, 200, "Completed"), (10, 106, 3, 1, 1000, "Completed"),
     (11, 106, 3, 2, 150, "Completed"), (12, 108, 4, 3, 1200, "Cancelled")],
    "order_item_id int, order_id int, customer_key int, product_key int, "
    "sales_amount int, order_status string")

save("gold.fact_sales_order_item", lines
    .withColumn("sales_amount", F.col("sales_amount").cast("decimal(14,2)")))

display(spark.sql("""SELECT COUNT(*) AS line_count, COUNT(DISTINCT order_id) AS orders,
SUM(sales_amount) AS sales
FROM gold.fact_sales_order_item WHERE order_status = 'Completed'"""))
```

**Expected:** **11** completed lines, **7** orders, and **6,300.00**.

<details>
<summary><b>See the saved rows</b></summary>

**Optional Cell 01A · Inspect one customer's lines.** Pune has two customers, Asha (key 1) and John (key 4).

```python
display(spark.sql("""SELECT * FROM gold.fact_sales_order_item
WHERE customer_key IN (1, 4) ORDER BY order_id, order_item_id"""))
```

**Expected:** six lines in four orders. Order 108 is `Cancelled` and worth **1,200.00**.

</details>

### Step 2 — Create the model

**Work in** · Lakehouse, then semantic model

The model holds the three tables and two **relationships**. A relationship lets a city or a category filter the sales lines.

1. Open the Lakehouse `lh_ecomsphere_s27`.
2. Select **New semantic model**.
3. Name it `sm_ecomsphere_s27`, select the three tables, and select **OK**.
4. In the model, switch from **Viewing** to **Editing** in the top-right corner.

> [!CAUTION]
> Changes in Editing mode save as you make them and can't be undone. Leave each table's **Storage mode** as **Direct Lake**.

5. On the ribbon, select **Manage relationships**. Delete any relationship already listed.
6. Select **New relationship**, set the values below, and select **Ok**.

   | Side | Table | Column |
   |---|---|---|
   | From | `fact_sales_order_item` | `customer_key` |
   | To | `dim_customer` | `customer_key` |

7. Select **New relationship** again, set the values below, and select **Ok**.

   | Side | Table | Column |
   |---|---|---|
   | From | `fact_sales_order_item` | `product_key` |
   | To | `dim_product` | `product_key` |

**Expected:** two many-to-one relationships, each with a single filter direction.

8. Close the window.

### Step 3 — Replace the dragged column

**Work in** · Report, then semantic model

The quickest report adds the amount column to a table. Power BI then sums every line, whatever its status. John's cancelled order is worth 1,200.00, so predict what Pune will show.

1. On the model ribbon, select **New report**.
2. In the **Visualizations** pane, select **Table**.
3. In the **Data** pane, tick `city` under `dim_customer`.
4. Tick `sales_amount` under `fact_sales_order_item`.

**Expected:** Pune **4,150.00** and a total of **7,500.00**. Real Pune sales are 2,950.00, so the cancelled order is included.

5. Select **File → Save** and name the report `rpt_s27_sales`.
6. Go back to the model tab. In the **Data** pane, select `fact_sales_order_item`.
7. Select **New measure**, paste **Measure 01**, and press **Enter**.

**Measure 01 · Sales**

```dax
Sales =
CALCULATE(
    SUM(fact_sales_order_item[sales_amount]),
    fact_sales_order_item[order_status] = "Completed"
)
```

`CALCULATE` computes the sum with one more filter: completed lines only.

> [!IMPORTANT]
> Save the report before every reload, or your latest visual changes are lost. If it reopens in reading view, select **Edit**.

8. Return to the report and reload the page. Select the table visual, untick `sales_amount`, and tick `Sales`.

**Check your result.**

| City | Dragged column | `Sales` |
|---|---:|---:|
| Delhi | 1,950.00 | 1,950.00 |
| Mumbai | 1,400.00 | 1,400.00 |
| Pune | 4,150.00 | 2,950.00 |
| **Total** | 7,500.00 | 6,300.00 |

Only Pune changes, because only Pune has a cancelled line.

### Step 4 — Calculate the average order value

**Work in** · Semantic model, then report

Work Pune by hand first. Its completed sales are 2,950.00.

| Pune order | Lines | Order value |
|---|---|---:|
| 101 (Asha) | 500.00 and 300.00 | 800.00 |
| 102 (Asha) | 150.00 and 1,200.00 | 1,350.00 |
| 107 (John) | 800.00 | 800.00 |

Three orders give 2,950.00 ÷ 3 = **983.33**. First, try the obvious measure and see what it divides by.

1. In the model, with `fact_sales_order_item` selected, add **Measure 02** with **New measure**.

**Measure 02 · Average line**

```dax
Average line =
CALCULATE(
    AVERAGE(fact_sales_order_item[sales_amount]),
    fact_sales_order_item[order_status] = "Completed"
)
```

2. Return to the report, save it, reload the page, and tick `Average line` in the table visual.

**Expected:** Pune **590.00** and a total of **572.73**.

**Follow the Pune row.** The filter keeps five completed Pune lines. `AVERAGE` adds them to 2,950.00 and divides by **5 lines**, not 3 orders.

3. In the model, add **Measure 03**. It counts each order number once.

**Measure 03 · Orders**

```dax
Orders =
CALCULATE(
    DISTINCTCOUNT(fact_sales_order_item[order_id]),
    fact_sales_order_item[order_status] = "Completed"
)
```

4. Add **Measure 04**. It divides the two measures.

**Measure 04 · Average order value**

```dax
Average order value = DIVIDE([Sales], [Orders])
```

5. Return to the report, save it, and reload the page. In the table visual, untick `Average line`, then tick `Orders` and `Average order value`.

**Check your result.**

| City | `Sales` | `Orders` | `Average line` | `Average order value` |
|---|---:|---:|---:|---:|
| Delhi | 1,950.00 | 2 | 487.50 | 975.00 |
| Mumbai | 1,400.00 | 2 | 700.00 | 700.00 |
| Pune | 2,950.00 | 3 | 590.00 | 983.33 |
| **Total** | 6,300.00 | 7 | 572.73 | 900.00 |

Mumbai matches in both columns because each of its orders has one line. A check on Mumbai alone would miss the mistake.

<details>
<summary><b>Why DIVIDE instead of the / sign</b></summary>

A row with no orders would divide by zero. `DIVIDE` returns a blank value there instead of an error or infinity.

</details>

> [!NOTE]
> The total, 900.00, is not the average of the three city values. It is 6,300.00 ÷ 7, calculated again with no city filter.

### Step 5 — Show each city's share

**Work in** · Semantic model, then report

A city's share is its sales divided by the sales of all cities. Each report row filters to one city, so the measure must remove that filter for the bottom number. Predict Pune's share of 6,300.00 before you build it.

1. In the model, add **Measure 05**. It is deliberately incomplete.

**Measure 05 · Sales share, first try**

```dax
Sales share = DIVIDE([Sales], [Sales])
```

2. Return to the report, save it, reload the page, and tick `Sales share`.

**Expected:** every row shows **1**. Both numbers use the same city filter.

3. In the model, select the measure `Sales share`, replace its formula with **Measure 06**, and press **Enter**.

**Measure 06 · Sales share**

```dax
Sales share =
VAR city_sales = [Sales]
VAR all_city_sales =
    CALCULATE([Sales], REMOVEFILTERS(dim_customer[city]))
RETURN
    DIVIDE(city_sales, all_city_sales)
```

`VAR` names a value so the last line reads clearly. `REMOVEFILTERS` clears the city filter for that one value.

4. With `Sales share` still selected, find **Format** in the **Properties** pane and choose **Percentage**.
5. Return to the report, save it, and reload the page.

**Check your result.**

| City | First try | Fixed |
|---|---:|---:|
| Delhi | 1 | 30.95% |
| Mumbai | 1 | 22.22% |
| Pune | 1 | 46.83% |
| **Total** | 1 | 100.00% |

> [!TIP]
> If you can't find the format setting, the values show as decimals. Pune is then about 0.468.

### Step 6 — Read the orders by category

**Work in** · Report

One order can contain products from two categories. Order 105 has a USB Cable (Accessories) and a Mechanical Keyboard (Computing).

1. In the report, select an empty area of the canvas.
2. Add a second **Table** visual.
3. Tick `category` under `dim_product`, then `Sales` and `Orders`.
4. Save the report.

**Expected:**

| Category | `Sales` | `Orders` |
|---|---:|---:|
| Accessories | 1,300.00 | 3 |
| Audio | 2,400.00 | 2 |
| Computing | 2,600.00 | 4 |
| **Total** | 6,300.00 | 7 |

The category order counts add to 9, but the total is 7. Orders 102 and 105 each appear in two categories. The total counts each order once.

`Sales` adds across rows. A distinct count does not, so never add up the rows to get its total.

### Step 7 — Check the model against the table

**Work in** · Semantic model for **Query 01**, then the notebook for **Cell 02**

A report can look right and still use a wrong rule. Compare two independent calculations: the measures in the model, and SQL on the Gold table.

1. In your workspace, find `sm_ecomsphere_s27`, select **...**, then **Write DAX queries**.
2. Paste **Query 01** and select **Run**.

**Query 01 · Read the measures by city and in total**

```dax
EVALUATE
SUMMARIZECOLUMNS(
    dim_customer[city],
    "Sales", [Sales],
    "Orders", [Orders],
    "Average order value", [Average order value],
    "Sales share", [Sales share]
)
ORDER BY dim_customer[city]

EVALUATE
ROW(
    "Sales", [Sales],
    "Orders", [Orders],
    "Average order value", [Average order value]
)
```

The first result has one row for each city. The second is the grand total.

> [!TIP]
> Results can appear without number formats. If **Write DAX queries** is not offered for this model, compare **Cell 02** with your report table.

3. In the notebook, add **Cell 02** and run it. It calculates the same values without the model.

**Cell 02 · Calculate the same values with SQL**

```python
joined = """FROM gold.fact_sales_order_item f
JOIN gold.dim_customer c ON f.customer_key = c.customer_key
WHERE f.order_status = 'Completed'"""

display(spark.sql(f"""
SELECT c.city, SUM(f.sales_amount) AS sales, COUNT(DISTINCT f.order_id) AS orders,
  ROUND(SUM(f.sales_amount) / COUNT(DISTINCT f.order_id), 2) AS average_order_value,
  ROUND(SUM(f.sales_amount) / SUM(SUM(f.sales_amount)) OVER (), 4) AS sales_share
{joined} GROUP BY c.city ORDER BY c.city"""))

display(spark.sql(f"""
SELECT SUM(f.sales_amount) AS sales, COUNT(DISTINCT f.order_id) AS orders,
  ROUND(SUM(f.sales_amount) / COUNT(DISTINCT f.order_id), 2) AS average_order_value
{joined}"""))
```

**Check your result.** Both methods give these values.

| City | Sales | Orders | Average order value | Share |
|---|---:|---:|---:|---:|
| Delhi | 1,950.00 | 2 | 975.00 | 0.3095 |
| Mumbai | 1,400.00 | 2 | 700.00 | 0.2222 |
| Pune | 2,950.00 | 3 | 983.33 | 0.4683 |
| **Total** | 6,300.00 | 7 | 900.00 | — |

This proves the measures by city and in total. It does not prove the category table, which needs its own query with a join to `dim_product`.

<details>
<summary><b>Restart the lab</b></summary>

1. In the notebook, run **Cell 01** to restore the 12 lines.
2. In the model, refresh it from the ribbon.
3. To write the measures again, delete them in the **Data** pane. The relationships stay.

</details>

## Try these

1. A measure averages a column of line amounts and is named "Average basket". What would you check?
2. A share measure shows 100% on every row. Which filter is still applied to the bottom number?
3. Daily customer counts add to more than the monthly customer count. Is that an error?

## FAQ

<details>
<summary><b>What is the difference between a measure and a calculated column?</b></summary>

A measure is calculated when a visual asks for it, using that row's filters. A calculated column is worked out for each row of a table and saved in the model.

</details>

<details>
<summary><b>Should the average be stored in the Gold table instead?</b></summary>

An average can't be added or averaged again safely. Keep the amounts and order numbers, and let the measure divide at the grain the report asks for.

</details>

<details>
<summary><b>What does Sales share show on the category table?</b></summary>

It removes only the city filter. To show a category's share, write a measure that removes the category filter.

</details>

**Exam note.** For DP-600, know how `CALCULATE`, `REMOVEFILTERS`, and variables change a result. The quick rule: **a measure is calculated again for every cell, using the filters on that cell.**

## References

- [Power BI — DAX query view](https://learn.microsoft.com/en-us/power-bi/transform-model/dax-query-view)
- [Power BI — Edit semantic models in the service](https://learn.microsoft.com/en-us/power-bi/transform-model/service-edit-data-models)
- [DAX — DIVIDE](https://learn.microsoft.com/en-us/dax/divide-function-dax)
- [DAX — DISTINCTCOUNT](https://learn.microsoft.com/en-us/dax/distinctcount-function-dax)
- [DAX — REMOVEFILTERS](https://learn.microsoft.com/en-us/dax/removefilters-function-dax)
