# Session 26 — Power BI Semantic Models and Direct Lake

**60 minutes · Lakehouse · Semantic model · Power BI report · Direct Lake**

## Every city sold 6,300

eComSphere builds a sales report from correct Gold tables. The total is right, but the city breakdown is not.

| City | The report shows | Real sales |
|---|---:|---:|
| Delhi | 6,300.00 | 1,950.00 |
| Mumbai | 6,300.00 | 1,400.00 |
| Pune | 6,300.00 | 2,950.00 |

The model has both tables and no connection between them, so choosing a city does not filter any sales. How do you build a report that is right for every city, and know when it shows new data?

## The big picture

A **semantic model** is the layer a report reads. It holds the tables, how they connect, and the calculations with their business names. You build it once, and many reports can use it.

**Direct Lake** is a way for a model to read the Delta tables in OneLake directly, without keeping its own imported copy. You build a **Direct Lake on OneLake** model in this lab.

```mermaid
flowchart LR
    T["Gold Delta tables"] --> M["Semantic model"]
    M --> R["Report"]
    N["Notebook change"] --> T
    F["Refresh"] --> M
```

| Where you work | What you do there in this lab |
|---|---|
| **Lakehouse notebook** | Create the Gold tables, calculate the right answers, and change a row. |
| **Semantic model** | Connect the tables with **relationships**, which pass a filter from one table to another. Add **measures**, which are named calculations. |
| **Report** | Show sales by city, so you can see whether the model is right. |

You build the model, fix it, then change the data and watch when the report follows.

## Session agenda

| Time | Design question | What the exercise shows |
|---|---|---|
| 0–8 min | **What data do we start with?** | [Step 1](#step-1--create-the-gold-tables) · Create a small star. |
| 8–20 min | **What does a model with no connections show?** | [Step 2](#step-2--create-the-model) and [Step 3](#step-3--see-the-wrong-answer) · Every city shows the total. |
| 20–33 min | **How does a city filter reach sales?** | [Step 4](#step-4--connect-the-tables) · Add two relationships. |
| 33–40 min | **Is every row right?** | [Step 5](#step-5--check-every-city) · Compare with the tables. |
| 40–52 min | **When does the report see a change?** | [Step 6](#step-6--change-a-row-and-refresh) · Change a row, then refresh. |
| 52–60 min | **Which storage mode fits?** | [Step 7](#step-7--turn-updates-back-on-and-choose) · Compare the options. |

## What you need

- A Fabric workspace on an active Trial or paid capacity, where you can create items. Don't use **My workspace**, which does not support Direct Lake models.
- Permission to create a semantic model and a report. If **New semantic model** or **New report** is not offered, ask your workspace admin about your license and permissions.
- Nothing from earlier sessions. Step 1 creates all the data.

A **Cell** runs in a Spark notebook. Model and report actions happen in the Fabric web portal.

---

## Exercise

### Step 1 — Create the Gold tables

**Work in** · Lakehouse notebook · **Cell 01**, with optional **Cell 01A**

The sales table has one row for each **order line**, which is one product on an order. It stores a customer key and a product key. The two **dimension tables** hold the city and the category behind those keys. This shape is a **star schema**.

| Table | Rows | What you will use |
|---|---:|---|
| `gold.fact_sales_order_item` | 12 | Amount, status, and two keys |
| `gold.dim_customer` | 4 | Each customer's city |
| `gold.dim_product` | 5 | Each product's category |

Line 12 is cancelled. You use it later to test whether the report picks up a correction.

1. In your workspace, select **+ New item**, then search for and select **Lakehouse**.
2. Name it `lh_ecomsphere_s26`, leave **Lakehouse schemas** selected, and select **Create**.
3. On the ribbon, select **Open notebook → New notebook**.
4. Rename the notebook to `nb_s26_seed`.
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
    [(1, 1, 1, 500, "Completed"), (2, 1, 2, 300, "Completed"), (3, 2, 3, 1200, "Completed"),
     (4, 3, 4, 300, "Completed"), (5, 3, 1, 500, "Completed"), (6, 1, 2, 150, "Completed"),
     (7, 1, 3, 1200, "Completed"), (8, 4, 5, 800, "Completed"), (9, 2, 4, 200, "Completed"),
     (10, 3, 1, 1000, "Completed"), (11, 3, 2, 150, "Completed"), (12, 4, 3, 1200, "Cancelled")],
    "order_item_id int, customer_key int, product_key int, sales_amount int, order_status string")

save("gold.fact_sales_order_item", lines
    .withColumn("sales_amount", F.col("sales_amount").cast("decimal(14,2)")))

display(spark.sql("""SELECT COUNT(*) AS line_count, SUM(sales_amount) AS sales
FROM gold.fact_sales_order_item WHERE order_status = 'Completed'"""))
```

**Expected:** **11** completed lines and **6,300.00**.

<details>
<summary><b>See the saved rows</b></summary>

**Optional Cell 01A · Inspect the saved rows.** Find line 12 and the two customers in Pune.

```python
display(spark.sql("SELECT * FROM gold.fact_sales_order_item ORDER BY order_item_id DESC LIMIT 5"))
display(spark.sql("SELECT * FROM gold.dim_customer ORDER BY customer_key"))
```

**Expected:** line 12 is `Cancelled`, worth **1,200.00**, with customer key 4. Customers 1 (Asha) and 4 (John) are in Pune.

</details>

### Step 2 — Create the model

**Work in** · Lakehouse, then semantic model

Before building, work one city by hand. Pune has two customers. Asha's four lines add up to 2,150.00. John has one completed line of 800.00 and one cancelled line. Pune's sales are therefore **2,950.00**.

The model picks which tables a report can use. It does not copy their rows.

1. Open the Lakehouse `lh_ecomsphere_s26`.
2. Select **New semantic model**.
3. Name it `sm_ecomsphere_sales` and keep your class workspace.
4. Select the three tables: `fact_sales_order_item`, `dim_customer`, and `dim_product`.
5. Select **OK**. The model opens in the browser.

> [!TIP]
> If nothing opens, allow pop-ups for the Fabric site and open the model from your workspace.

6. In the top-right corner, switch from **Viewing** to **Editing**.
7. On the ribbon, select **Manage relationships**. Delete any relationship listed, then close the window.  
   *You start with no connections, so you can see their effect.*

> [!CAUTION]
> Changes in Editing mode save as you make them and can't be undone. Leave each table's **Storage mode** as **Direct Lake**. Changing it to **Import** can't be reversed.

### Step 3 — See the wrong answer

**Work in** · Semantic model, then report

A **measure** is a calculation saved in the model under a business name. `Sales` adds the amounts of completed lines, so every report uses the same rule.

```mermaid
flowchart LR
    C["dim_customer: Pune"] -. no connection .-> S["All sales lines"]
    S --> V["6,300.00"]
```

1. In the **Data** pane, select the table `fact_sales_order_item`.
2. On the ribbon, select **New measure**.
3. Paste **Measure 01** into the formula bar and press **Enter**.

**Measure 01 · Completed sales**

```dax
Sales =
CALCULATE(
    SUM(fact_sales_order_item[sales_amount]),
    fact_sales_order_item[order_status] = "Completed"
)
```

4. On the ribbon, select **New report**. A report opens in a new tab.
5. In the **Visualizations** pane, select **Table**.
6. In the **Data** pane, tick `city` under `dim_customer`.
7. Tick `Sales` under `fact_sales_order_item`.

**Expected:** three cities, and each shows **6,300.00**. The total is also 6,300.00.

**Follow the Pune row.** The row asks for sales where the city is Pune. The city lives in `dim_customer`. The amounts live in the sales table. Nothing connects the two, so the city filter stops at the customer table and `Sales` adds all 11 completed lines.

8. Select **File → Save**, name the report `rpt_s26_sales`, and choose your class workspace.

### Step 4 — Connect the tables

**Work in** · Semantic model, then report

A **relationship** joins a key in one table to the same key in another. Each customer appears once in `dim_customer` and many times in the sales table. That is a **one-to-many** relationship, and the filter travels from the one side to the many side.

```mermaid
flowchart LR
    C["dim_customer: one"] -->|customer_key| S["Sales lines: many"]
    P["dim_product: one"] -->|product_key| S
```

Before you add them, predict the Pune row.

1. Go back to the model tab, still in **Editing** mode.
2. Select **Manage relationships**, then **New relationship**.
3. Set the two sides to the values below. Leave every other setting as it is.

   | Side | Table | Column |
   |---|---|---|
   | From | `fact_sales_order_item` | `customer_key` |
   | To | `dim_customer` | `customer_key` |

4. Check that the relationship is many-to-one from sales to customer, with a single filter direction. Then select **Ok**.
5. Select **New relationship** again.
6. Choose the values below, check many-to-one and single direction, and select **Ok**.

   | Side | Table | Column |
   |---|---|---|
   | From | `fact_sales_order_item` | `product_key` |
   | To | `dim_product` | `product_key` |

7. Close the window.
8. Go back to the report tab and reload the page.

**Check your result.**

| City | Before | After |
|---|---:|---:|
| Delhi | 6,300.00 | 1,950.00 |
| Mumbai | 6,300.00 | 1,400.00 |
| Pune | 6,300.00 | 2,950.00 |
| **Total** | 6,300.00 | 6,300.00 |

The total did not change. Only the rows did.

<details>
<summary><b>Why the filter goes in one direction</b></summary>

A city or category narrows the sales. Sales rarely need to narrow the list of cities. A single direction from each dimension keeps the result predictable.

</details>

### Step 5 — Check every city

**Work in** · Notebook for **Cell 02**, then the report

A matching total proved nothing in Step 3, because a model with no relationships also showed 6,300.00. Check the rows. **Cell 02** calculates them from the tables, without the model.

1. Add **Cell 02** and run it.

**Cell 02 · Calculate sales by city and category**

```python
for dimension, key, column in [("dim_customer", "customer_key", "city"),
                               ("dim_product", "product_key", "category")]:
    display(spark.sql(f"""
    SELECT d.{column}, SUM(f.sales_amount) AS sales
    FROM gold.fact_sales_order_item f
    JOIN gold.{dimension} d ON f.{key} = d.{key}
    WHERE f.order_status = 'Completed'
    GROUP BY d.{column} ORDER BY d.{column}"""))
```

**Expected:** Delhi **1,950.00**, Mumbai **1,400.00**, Pune **2,950.00**. Accessories **1,300.00**, Audio **2,400.00**, Computing **2,600.00**.

2. In the report, select an empty area of the canvas.
3. Add a second **Table** visual with `category` from `dim_product` and `Sales`.
4. Save the report.

**Expected:** the two visuals match the two results of **Cell 02**. Both relationships work.

This compares two small groupings. It does not test every combination of city, category, and date in a larger model.

### Step 6 — Change a row and refresh

**Work in** · Model settings, notebook for **Cell 03**, then the report

A Direct Lake model reads a particular version of the Delta tables. A **refresh** moves it to the latest version. This is called **framing**. It updates which files the model reads and does not copy the rows.

By default the model notices changes and refreshes itself. Turn that off first, so you can see each stage.

1. In your workspace, find `sm_ecomsphere_sales`, select **...**, then **Settings**.
2. Expand **Refresh** and turn off **Keep your Direct Lake data up to date**. Apply the change.

The correction makes line 12 completed. It belongs to John in Pune and is worth 1,200.00. Predict the new total and the new Pune row.

3. In the notebook, add **Cell 03** and run it **once**.

**Cell 03 · Complete the cancelled line**

```python
spark.sql("""UPDATE gold.fact_sales_order_item
SET order_status = 'Completed' WHERE order_item_id = 12""")

display(spark.sql("""SELECT SUM(sales_amount) AS sales
FROM gold.fact_sales_order_item WHERE order_status = 'Completed'"""))
```

**Expected:** the table now gives **7,500.00**.

4. Reload the report tab.

**Expected:** the report still shows a total of **6,300.00**. The model is reading the earlier version.

5. Open the model, and on the ribbon select **Refresh**.
6. Reload the report tab.

**Check your result.**

| Row | Before refresh | After refresh |
|---|---:|---:|
| Pune | 2,950.00 | 4,150.00 |
| Audio | 2,400.00 | 3,600.00 |
| **Total** | 6,300.00 | 7,500.00 |

The other rows stay the same, because line 12 belongs only to Pune and Audio.

> [!NOTE]
> The notebook changes the table. A refresh changes what the model reads. A report reload asks the model again.

### Step 7 — Turn updates back on and choose

**Work in** · Model settings

Turning updates off helped you watch framing. Most models should pick up changes on their own. A team turns it off when a load has several stages and readers should see the data only after all of them finish.

1. Open the settings of `sm_ecomsphere_sales` again.
2. Expand **Refresh**, turn **Keep your Direct Lake data up to date** back on, and apply the change.

| Option | Where the model reads data | Can fall back to DirectQuery | Fits when |
|---|---|---|---|
| **Direct Lake on OneLake** | Delta tables in OneLake, from one or more sources | No | Large Gold tables that reports should read without an import copy |
| **Direct Lake on SQL endpoints** | Delta tables found through one source's SQL analytics endpoint | Yes | You need that fallback or the endpoint's permission checks |
| **Import** | A copy held inside the model | Not applicable | Data is small enough to copy and a scheduled refresh is acceptable |

**Fallback to DirectQuery** means the model sends the query to the SQL analytics endpoint when Direct Lake cannot answer it. That endpoint query is usually slower.

<details>
<summary><b>Can a Direct Lake model use a SQL view?</b></summary>

Not in Direct Lake on OneLake, unless the view is a materialized view stored in the Lakehouse. With Direct Lake on SQL endpoints, a table based on a view falls back to DirectQuery.

</details>

<details>
<summary><b>Restart the lab</b></summary>

1. In the notebook, run **Cell 01** to restore the 12 rows. Line 12 is cancelled again.
2. Refresh the model. The relationships and the measure stay.
3. To replay the wrong answer, delete both relationships in **Manage relationships**.

</details>

## Try these

1. A report shows the same number on every product category. What would you check first?
2. A load writes three tables one after another. Readers must not see a half-finished load. What setting would you change?
3. The grand total matches the source, but a manager says one city looks wrong. Why is the total not enough?

## FAQ

<details>
<summary><b>Is a Direct Lake model always up to date?</b></summary>

It shows the version it last framed. With automatic updates on, framing follows changes. With updates off, or after a failed refresh, it can show older data.

</details>

<details>
<summary><b>Why use a measure instead of adding the column in each report?</b></summary>

The measure keeps the rule for a sale in one place. Each report gets the same answer.

</details>

<details>
<summary><b>Do relationships change the Delta tables?</b></summary>

No. They belong to the semantic model.

</details>

**Exam note.** For DP-600, know how to design a star schema in a semantic model and choose a storage mode. The quick rule: **filters travel from dimensions to facts, and a Direct Lake refresh updates what the model reads.**

## References

- [Fabric — Direct Lake overview](https://learn.microsoft.com/en-us/fabric/fundamentals/direct-lake-overview)
- [Fabric — How Direct Lake works](https://learn.microsoft.com/en-us/fabric/fundamentals/direct-lake-how-it-works)
- [Fabric — Model Direct Lake in the web](https://learn.microsoft.com/en-us/fabric/fundamentals/direct-lake-web-modeling)
- [Power BI — Edit semantic models in the service](https://learn.microsoft.com/en-us/power-bi/transform-model/service-edit-data-models)
