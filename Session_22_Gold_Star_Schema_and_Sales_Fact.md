# Session 22 — Gold Star Schema and Sales Fact Table

**60 minutes · Lakehouse · Notebook · PySpark · Delta `MERGE`**

## Where did the missing 800 go?

Two people build reports from the same eComSphere sales data in **Silver**. One groups the sales by product category. The other groups them by customer city.

| Report | Order-line sales value |
|---|---:|
| By product category | 6,700.00 |
| By customer city | 7,500.00 |

Both reports are meant to cover the same order lines. **Where could an 800.00 sale disappear between the source and the report?** In Step 2, you’ll use the two queries to find out. Then you’ll decide what Gold must do to keep that sale in the total.

## Why build a Gold layer?

Silver gives you trusted order lines, customers and products. As more reports use those records, someone has to decide **which rows count as sales, what each row represents, how to group it, and what to do when details are missing**. If each report makes those decisions independently, the totals can drift.

**Gold prepares data for a defined business use.** Here, the business needs sales by product category, customer city and month. A star schema gives these reports one set of sales measurements and reusable lookup tables for grouping and filtering.

## What you will build

You’ll use a **Gold star schema** to define how the reports find their descriptions and preserve the sales value.

- A **fact table** stores the events and their measurements. Here, it stores **one row per order line**, including quantity and sales amount.
- A **dimension table** gives you descriptions to group or filter by, such as a product category or a customer city.
- An **order line** is one entry in a purchase. Buying two mice and one keyboard makes **one order with two lines**. The mouse line has quantity two.

In this lab, **order-line sales value** is quantity × unit price. It includes placed, shipped and delivered orders. Payment status and revenue recognition are separate business questions.

```mermaid
flowchart TB
    D["Date"] --- F["Sales fact"]
    C["Customer"] --- F
    P["Product"] --- F
    F --- M["Payment method"]
    F --- S["Order status"]
    F --- H["Channel"]
```

Use the star above to orient yourself. In the exercise, you’ll see **three Silver inputs → six Gold dimensions → one sales fact → a reconciled report**. Steps 1–8 show the changes at each point.

## Session agenda

| Time | Design question | What the exercise shows |
|---|---|---|
| 0–5 min | **Why do we need Gold?** | Start with the report totals of 6,700.00 and 7,500.00. Predict where the difference came from. |
| 5–15 min | **What happens when each report builds its own joins?** | [Steps 1–2](#step-1--create-the-silver-tables) · Establish the Silver baseline and find the missing sale. |
| 15–28 min | **What should one row represent, and how should it keep its links?** | [Step 3](#step-3--plan-the-star-and-test-simple-keys) · Choose the grain, read the ER diagram and observe what happens when keys are regenerated. |
| 28–44 min | **How do we keep every sale while looking up its details?** | [Steps 4–6](#step-4--build-the-date-customer-and-product-dimensions) · Build the six dimensions and verify the first Gold load. |
| 44–54 min | **What should change when new data arrives?** | [Step 7](#step-7--load-new-data-and-a-late-product) · Watch a new channel, an updated status and a late product change the model. |
| 54–60 min | **How do we know Gold is ready to serve a report?** | [Step 8](#step-8--check-the-result) · Reconcile order-line counts and sales value, then run the report. |

## What you need

- A Fabric workspace on an active Trial or paid capacity, where you can create items.
- Nothing from earlier sessions. Step 1 creates all the data.

Run every code block in one notebook. Add one new cell for each block, in the order shown.

## Exercise

### Step 1 — Create the Silver tables

Set up the same starting data for both reports. The total before joining anything is your baseline. It gives you a way to tell whether a reporting query dropped or repeated an order line.

| Silver table | One row for each | Rows |
|---|---|---:|
| `dbo.silver_order_line` | Order line (`order_item_id`) | 12 |
| `dbo.silver_customer_profile` | Customer | 4 |
| `dbo.silver_product_master` | Product variant | 4 |

A **product variant** is the exact item sold, such as one size or colour. Here each product has one variant.

#### Silver model · Three tables to start from

The order line carries the source IDs used to find a customer and a product. A product can be missing at this point, which is the case you’ll investigate in Step 2.

```mermaid
erDiagram
    direction TB
    silver_customer_profile ||..o{ silver_order_line : "customer_id"
    silver_product_master |o..o{ silver_order_line : "variant_id"
    silver_customer_profile {
        int customer_id PK
        string full_name
        string city
    }
    silver_product_master {
        int variant_id PK
        string product_name
        string category
    }
    silver_order_line {
        int order_item_id PK
        int order_id
        int customer_id FK
        int variant_id FK
        date order_date
        int quantity
        decimal line_amount
    }
```

**Read the relationship:** one customer can appear on many order lines. In this sample, an order line can have zero or one matching product row in Silver. The key labels show the logical model.

1. In your workspace, select **+ New item**, then search for and select **Lakehouse**. Name it `lh_ecomsphere_s22`, leave **Lakehouse schemas** selected, and select **Create**.
2. On the ribbon, select **Open notebook → New notebook**. Rename it `nb_s22_gold_sales`.
3. Add **Cell 01** and run it. It removes any tables from an earlier try and writes the three Silver tables.

**Cell 01 · Create the Silver tables**

```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window

for t in ["fact_sales_order_item", "dim_date", "dim_customer", "dim_product",
          "dim_payment_method", "dim_order_status", "dim_channel"]:
    spark.sql(f"DROP TABLE IF EXISTS gold.{t}")

def save(table, rows, schema):
    (spark.createDataFrame(rows, schema).write.mode("overwrite")
        .option("overwriteSchema", True).saveAsTable(table))

save("dbo.silver_customer_profile",
     [(101, "Asha", "Pune"), (102, "Ravi", "Mumbai"), (103, "Meera", "Delhi"), (104, "John", "Pune")],
     "customer_id int, full_name string, city string")

save("dbo.silver_product_master",
     [(1, "Mechanical Keyboard", "Computing"), (2, "Wireless Mouse", "Computing"),
      (3, "Headphones", "Audio"), (4, "USB Cable", "Accessories")],
     "variant_id int, product_name string, category string")

# order_item_id, order_id, date, customer_id, variant_id, status, channel, payment, quantity, price
lines = [
    (1, 1001, "2026-12-01", 101, 1, "DELIVERED", "WEB", "UPI", 1, 500),
    (2, 1001, "2026-12-01", 101, 2, "DELIVERED", "WEB", "UPI", 2, 150),
    (3, 1002, "2026-12-02", 102, 3, "DELIVERED", "APP", "CARD", 1, 1200),
    (4, 1003, "2026-12-03", 103, 4, "DELIVERED", "WEB", "COD", 3, 100),
    (5, 1003, "2026-12-03", 103, 1, "DELIVERED", "WEB", "COD", 1, 500),
    (6, 1004, "2026-12-04", 101, 2, "SHIPPED", "APP", "UPI", 1, 150),
    (7, 1004, "2026-12-04", 101, 3, "SHIPPED", "APP", "UPI", 1, 1200),
    (8, 1005, "2026-12-05", 104, 5, "DELIVERED", "WEB", "CARD", 2, 400),
    (9, 1006, "2026-12-06", 102, 4, "SHIPPED", "WEB", "UPI", 2, 100),
    (10, 1007, "2026-12-07", 103, 1, "PLACED", "APP", "COD", 2, 500),
    (11, 1007, "2026-12-07", 103, 2, "PLACED", "APP", "COD", 1, 150),
    (12, 1008, "2026-12-08", 104, 3, "PLACED", "WEB", "UPI", 1, 1200),
]
line_schema = ("order_item_id int, order_id int, order_date string, customer_id int, variant_id int, "
               "order_status string, channel string, payment_method string, quantity int, unit_price int")

def silver_lines(rows, updated_at):
    return (spark.createDataFrame(rows, line_schema)
        .withColumn("order_date", F.to_date("order_date"))
        .withColumn("unit_price", F.col("unit_price").cast("decimal(12,2)"))
        .withColumn("line_amount", (F.col("quantity") * F.col("unit_price")).cast("decimal(14,2)"))
        .withColumn("source_updated_at", F.lit(updated_at).cast("timestamp")))

(silver_lines(lines, "2026-12-08 09:00:00").write.mode("overwrite")
    .option("overwriteSchema", True).saveAsTable("dbo.silver_order_line"))
print("Silver tables are ready")
```

4. Add **Cell 02** and run it.

**Cell 02 · Check the starting data**

```python
display(spark.sql("""
SELECT COUNT(*) AS line_count,
       COUNT(DISTINCT order_item_id) AS distinct_items,
       COUNT(DISTINCT order_id) AS orders,
       SUM(line_amount) AS total_sales
FROM dbo.silver_order_line
"""))
```

**Expected:** 12 lines, 12 distinct items, 8 orders and **7,500.00** in order-line sales value. Use this as your baseline when you compare reports.

### Step 2 — Find the missing sale

Two reports build their own joins to Silver. Before running them, ask what should happen to a sale if its product details are missing. Use **Cell 02** as your baseline, then run Cells **03–04** to see what each report does.

1. Add **Cell 03** and run it. It is the first report: sales by category.

**Cell 03 · Report A: sales by category**

```python
report_a = spark.sql("""
SELECT p.category, SUM(l.line_amount) AS sales
FROM dbo.silver_order_line l
JOIN dbo.silver_product_master p ON l.variant_id = p.variant_id
GROUP BY p.category
ORDER BY p.category
""")
display(report_a)
print("Report A total:", report_a.agg(F.sum("sales")).first()[0])
```

**Expected:** Accessories 500.00, Audio 3600.00, Computing 2600.00. Total **6700.00**.

2. Add **Cell 04** and run it. It is the second report: sales by city.

**Cell 04 · Report B: sales by city**

```python
report_b = spark.sql("""
SELECT c.city, SUM(l.line_amount) AS sales
FROM dbo.silver_order_line l
LEFT JOIN dbo.silver_customer_profile c ON l.customer_id = c.customer_id
GROUP BY c.city
ORDER BY c.city
""")
display(report_b)
print("Report B total:", report_b.agg(F.sum("sales")).first()[0])
```

**Expected:** Delhi 1950.00, Mumbai 1400.00, Pune 4150.00. Total **7500.00**.

The difference is **800.00**. Order line `8` refers to product variant `5`, which hasn’t arrived in the product table.

| Report | Join used | What happened to order line 8 |
|---|---|---|
| A · By category | Inner `JOIN` to product | The unmatched line was dropped. Its 800.00 is missing from the total. |
| B · By city | `LEFT JOIN` to customer | The line was retained. It contributes 800.00 to the total. |

```mermaid
flowchart LR
    L["Silver line 8: sale value 800"] --> P["Inner join to products"]
    L --> C["Left join to customers"]
    P -->|Variant missing| A["Line dropped"]
    C -->|Line retained| B["800 included"]
```

**Design decision:** Keep the sale in the shared Gold fact. Give missing product details an **Unknown** category until the product arrives. Every report that uses the model can include that value.

### Step 3 — Plan the star and test simple keys

#### Decide what one fact row represents

The **grain** is what one row represents. Pick it by asking which events the report needs to count, sum or compare.

| Business question | Grain that fits the question | Why |
|---|---|---|
| What did we sell by product and month? | One row per order line | A single order can contain several products. The report needs each line’s product and amount. |
| How long did an order take to deliver? | One row per order, if measuring whole-order delivery | The time belongs to the whole order. |
| How many times did customers try to pay? | One row per payment attempt | One order can have multiple attempts. |

**For this Gold sales model, one fact row represents one order line.** That is the level at which quantity and sales amount belong, with enough detail to group by product, customer or date.

Think back to the order with two lines. It needs two fact rows. If the whole order has one payment of 800.00 and you copy that amount to both lines, summing it gives **1,600.00**. Each line can carry its own sales amount. An order-level payment needs its own grain.

```mermaid
flowchart TB
    O["One order"] --> A["Mouse line: quantity 2"]
    O --> B["Keyboard line: quantity 1"]
    A --> F1["Fact row for the mouse line"]
    B --> F2["Fact row for the keyboard line"]
```

| Silver column | Where it goes in Gold | Why |
|---|---|---|
| `quantity`, `unit_price`, `line_amount` | Fact, as **measures** | Numbers about this line |
| `order_date` | `dim_date` | Group by day or month |
| `customer_id` | `dim_customer` | Group by customer or city |
| `variant_id` | `dim_product` | Group by product or category |
| `payment_method`, `order_status`, `channel` | Three small dimensions | Filter by each code |
| `order_id`, `order_item_id` | Fact | Identify the line. An id kept in the fact with no dimension of its own is a **degenerate dimension**. |

Add up `sales_amount` to get order-line sales value. Use `unit_price` to explain an individual line’s amount.

#### See why product keys must stay stable

The **natural key** identifies a record in the source. For example, `variant_id` identifies a product variant. A **surrogate key** is the identifier Gold assigns to that product dimension row. The fact stores the Gold key so a report can look up the product’s name and category.

| Where you look | What you see for order line `2` |
|---|---|
| Silver order line | Variant `2`, quantity `2`, unit price `150.00` |
| Gold sales fact | Product key `2`, sales amount `300.00` |
| Gold product dimension | Product key `2` describes Wireless Mouse in Computing. |

**Why a star here?** The sales events stay in one fact table. The dimensions hold the shared descriptions such as city, category and month. Reports can change their groupings while relying on the same sales amount and the same lookup rules. A summary for a specific dashboard can be built from this detail when needed.

#### Gold model · The complete star

**PK** marks the field that identifies a row. **FK** marks a field that points to a dimension row. Each Gold dimension row can describe many fact rows. In this lab, every fact key has one dimension match, including the **Unknown** rows for missing lookups. The date key comes from the calendar.

```mermaid
erDiagram
    direction TB
    dim_date ||..o{ fact_sales_order_item : "order_date_key"
    dim_customer ||..o{ fact_sales_order_item : "customer_key"
    dim_product ||..o{ fact_sales_order_item : "product_key"
    fact_sales_order_item }o..|| dim_payment_method : "payment_method_key"
    fact_sales_order_item }o..|| dim_order_status : "order_status_key"
    fact_sales_order_item }o..|| dim_channel : "channel_key"
    dim_date {
        int date_key PK
        date full_date
        string month_name
        string day_name
    }
    dim_customer {
        int customer_key PK
        int customer_id "Source ID"
        string full_name
        string city
    }
    dim_product {
        int product_key PK
        int variant_id "Source ID"
        string product_name
        string category
    }
    fact_sales_order_item {
        int order_item_id PK
        int order_id
        int order_date_key FK
        int customer_key FK
        int product_key FK
        int payment_method_key FK
        int order_status_key FK
        int channel_key FK
        int quantity
        decimal unit_price
        decimal sales_amount
        timestamp source_updated_at
    }
    dim_payment_method {
        int payment_method_key PK
        string payment_method_code
    }
    dim_order_status {
        int order_status_key PK
        string order_status_code
    }
    dim_channel {
        int channel_key PK
        string channel_code
    }
```

The diagram shows logical keys and reporting joins. The notebook checks the fact grain and merges rows using `order_item_id`.

The matching numbers in this example come from the sample data. The source ID and Gold key have different roles.

The simplest way to make Gold keys is to number the rows each time you build the dimension. **Cells 05 and 06 simulate numbering the products from scratch**. They display the keys in memory without saving a dimension.

1. Add **Cell 05** and run it. It numbers the products in name order, without saving anything.

**Cell 05 · Number the products**

```python
def number_products(products):
    return products.withColumn("product_key", F.row_number().over(Window.orderBy("product_name")))

today = spark.table("dbo.silver_product_master")
display(number_products(today).orderBy("product_key"))
```

**Expected:** Headphones 1, Mechanical Keyboard 2, USB Cable 3, Wireless Mouse 4.

2. Add **Cell 06** and run it. It pretends that a new product arrives tomorrow, numbers the list again and compares the keys. It changes no table.

**Cell 06 · Number them again tomorrow**

```python
new_product = spark.createDataFrame(
    [(6, "Bluetooth Speaker", "Audio")], "variant_id int, product_name string, category string")
tomorrow = today.unionByName(new_product)

display(number_products(today).selectExpr("product_name", "product_key AS key_today")
    .join(number_products(tomorrow).selectExpr("product_name", "product_key AS key_tomorrow"), "product_name")
    .orderBy("key_today"))
```

**Expected:** every key moves by one. Headphones goes from 1 to 2.

```mermaid
flowchart LR
    F["Saved fact points to product key 1"] --> A["Original numbering"]
    F --> B["Number again after a new product"]
    A --> H["Key 1: Headphones"]
    B --> S["Key 1: Bluetooth Speaker"]
```

In the simulation, a fact saved with product key `1` would change meaning from Headphones to Bluetooth Speaker even though its own fields never changed. **Design decision:** keep each existing Gold key and give a new product the next unused key. Cells **07–12** put that rule into practice.

### Step 4 — Build the date, customer and product dimensions

Now give each row a key that stays. Assign a key when a dimension row first arrives. A known customer or product keeps its key. If a description changes, this lab updates the description in place.

| Dimension | How the key works |
|---|---|
| Date | The calendar date is written as a number, such as `20261201`. This lab covers December 2026. |
| Customer, product and the three code dimensions | New records get a Gold key. Each of these five dimensions also has an **Unknown** row with key `-1`. |

```mermaid
flowchart LR
    A["Read a customer or product"] --> B{"Source ID known?"}
    B -->|Yes| C["Keep its Gold key"]
    B -->|No| D["Assign the next Gold key"]
    C --> E["Merge the dimension row"]
    D --> E
```

The loader makes this decision for customer, product and each code dimension. The date dimension builds keys directly from dates.

1. Add **Cell 07** and run it. It defines the one function that loads any dimension. It has no output.

**Cell 07 · One loader for every dimension**

```python
def load_dim(table, key, natural, source):
    # First run only: create the table with its unknown row
    if not spark.catalog.tableExists(table):
        unknown = [F.lit(-1).alias(key)] + [
            F.lit(-1 if kind == "int" else "Unknown").cast(kind).alias(name) for name, kind in source.dtypes]
        spark.range(1).select(*unknown).write.saveAsTable(table)

    dim = spark.table(table)
    last_key = max(dim.agg(F.max(key)).first()[0], 0)

    # New natural keys get the next numbers. Known ones keep the key they have.
    new = (source.join(dim, natural, "left_anti")
        .withColumn(key, (F.lit(last_key) + F.row_number().over(Window.orderBy(natural))).cast("int")))
    known = dim.select(key, natural).join(source, natural)
    changes = new.unionByName(known)

    changes.createOrReplaceTempView("dim_changes")
    attributes = [c for c in source.columns if c != natural]
    update = ""
    if attributes:
        differs = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in attributes)
        assignments = ", ".join(f"t.{c} = s.{c}" for c in attributes)
        update = f"WHEN MATCHED AND ({differs}) THEN UPDATE SET {assignments}"
    spark.sql(f"""MERGE INTO {table} t USING dim_changes s ON t.{natural} = s.{natural}
        {update} WHEN NOT MATCHED THEN INSERT *""")
    print(table, "rows:", spark.table(table).count())
```

<details>
<summary><b>How the function works</b></summary>

- `left_anti` keeps the source rows that the dimension doesn't have yet.
- `row_number` counts those new rows from 1. Adding the largest existing key continues the sequence.
- `MERGE` inserts the new rows. It updates a known row only when a description changed, such as a new city. The old value is overwritten. Keeping history is a later topic.
- `<=>` compares two values and also treats two empty values as equal.

This way of numbering is safe when one run writes the dimension at a time.

</details>

2. Add **Cell 08** and run it. It creates the `gold` schema and the date dimension: one row for each day of December 2026.

**Cell 08 · Build the date dimension**

```python
spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

(spark.sql("SELECT explode(sequence(DATE'2026-12-01', DATE'2026-12-31')) AS full_date")
    .select(
        F.date_format("full_date", "yyyyMMdd").cast("int").alias("date_key"),
        "full_date",
        F.date_format("full_date", "MMMM").alias("month_name"),
        F.date_format("full_date", "EEEE").alias("day_name"))
    .write.mode("overwrite").saveAsTable("gold.dim_date"))

print("gold.dim_date rows:", spark.table("gold.dim_date").count())
```

**Expected:** 31 rows. The date key is the date written as a number, so rebuilding this table gives the same keys. It needs no row numbers.

3. Add **Cell 09** and run it. It loads the customer and product dimensions from Silver.

**Cell 09 · Load customers and products**

```python
def load_people_and_products():
    load_dim("gold.dim_customer", "customer_key", "customer_id",
             spark.table("dbo.silver_customer_profile"))
    load_dim("gold.dim_product", "product_key", "variant_id",
             spark.table("dbo.silver_product_master"))

load_people_and_products()
```

**Expected:** `gold.dim_customer rows: 5` and `gold.dim_product rows: 5`. Each has 4 real rows and the unknown row.

4. Add **Cell 10** and run it.

**Cell 10 · Look at the product dimension**

```python
display(spark.table("gold.dim_product").orderBy("product_key"))
```

**Expected:** key `-1` is Unknown. Keys 1 to 4 are variants 1 to 4.

### Step 5 — Build the three code dimensions

Reports need to filter sales by payment method, order status and channel as well. Build each list once and reuse it. The same stable-key rule applies to these dimensions, so adding a channel later preserves its existing keys.

```mermaid
flowchart LR
    A["Read the codes from Silver"] --> B["Keep distinct non-null codes"]
    B --> C["Payment method dimension"]
    B --> D["Order status dimension"]
    B --> E["Channel dimension"]
```

For example, many lines can arrive through `WEB`. They share one `WEB` row in `dim_channel`.

1. Add **Cell 11** and run it. For each code, it takes the different values found in Silver.

**Cell 11 · Load the code dimensions**

```python
def load_codes():
    lines = spark.table("dbo.silver_order_line")
    for column in ["payment_method", "order_status", "channel"]:
        codes = (lines.select(F.col(column).alias(f"{column}_code"))
                 .where(f"{column}_code IS NOT NULL").distinct())
        load_dim(f"gold.dim_{column}", f"{column}_key", f"{column}_code", codes)

load_codes()
```

**Expected:**

| Table | Rows | Real codes |
|---|---:|---|
| `gold.dim_payment_method` | 4 | CARD, COD, UPI |
| `gold.dim_order_status` | 4 | DELIVERED, PLACED, SHIPPED |
| `gold.dim_channel` | 3 | APP, WEB |

2. Add **Cell 12** and run it.

**Cell 12 · Look at one code dimension**

```python
display(spark.table("gold.dim_channel").orderBy("channel_key"))
```

**Expected:** `-1` Unknown, `1` APP, `2` WEB.

<details>
<summary><b>Why not leave the codes as text in the fact table?</b></summary>

Text in the fact also works for a small model. A dimension gives one place to add a readable name, a sort order or a group later, without rewriting the sales rows.

</details>

### Step 6 — Load the sales fact

Put the decision from Step 2 into the model. Use the Gold keys to describe each sale. When the product lookup fails, keep the line and assign key `-1`, which points to **Unknown**. **Cell 15** shows the exact sale that disappeared from the Silver category report.

```mermaid
flowchart LR
    A["Silver order line"] --> B{"Product found?"}
    B -->|Yes| K["Use matching product key"]
    B -->|No| U["Use Unknown key"]
    K --> F["Keep the line in Gold"]
    U --> F
```

1. Add and run **Cell 13**. It defines the function that prepares the fact rows. **Cell 14** calls it and saves the result.

**Cell 13 · Build the fact rows**

```python
def build_fact():
    lines = spark.table("dbo.silver_order_line")
    fact = lines

    lookups = [("customer", "customer_id", "customer_id"),
               ("product", "variant_id", "variant_id"),
               ("payment_method", "payment_method", "payment_method_code"),
               ("order_status", "order_status", "order_status_code"),
               ("channel", "channel", "channel_code")]
    for name, silver_column, natural in lookups:
        dim = spark.table(f"gold.dim_{name}").select(
            F.col(natural).alias(silver_column), f"{name}_key")
        fact = fact.join(dim, silver_column, "left")

    keys = [F.coalesce(f"{name}_key", F.lit(-1)).alias(f"{name}_key") for name, _, _ in lookups]
    fact = fact.select(
        "order_item_id", "order_id",
        F.date_format("order_date", "yyyyMMdd").cast("int").alias("order_date_key"),
        *keys,
        "quantity", "unit_price", F.col("line_amount").alias("sales_amount"),
        "source_updated_at")

    # Grain check: a join must never add or remove a line
    assert fact.count() == lines.count() == fact.select("order_item_id").distinct().count()
    return fact
```

Two rules in this code protect the totals:

- `left` keeps the order line when no dimension row matches, and `coalesce` gives it key `-1`.
- The `assert` stops the run if a join doubled or dropped a line.

2. Add **Cell 14** and run it. It saves the fact with `MERGE`, matching on `order_item_id`, and prints how many rows it inserted and updated.

**Cell 14 · Merge the fact table**

```python
def load_fact():
    table = "gold.fact_sales_order_item"
    fact = build_fact()
    if not spark.catalog.tableExists(table):
        fact.limit(0).write.saveAsTable(table)

    fact.createOrReplaceTempView("fact_changes")
    differs = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in fact.columns)
    spark.sql(f"""MERGE INTO {table} t USING fact_changes s ON t.order_item_id = s.order_item_id
        WHEN MATCHED AND ({differs}) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")

    done = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["operationMetrics"]
    print(table, "| rows:", spark.table(table).count(),
          "| inserted:", done.get("numTargetRowsInserted"),
          "| updated:", done.get("numTargetRowsUpdated"))

load_fact()
```

**Expected:** `rows: 12 | inserted: 12 | updated: 0`.

3. Add **Cell 15** and run it. It lists the sales that point to the unknown product.

**Cell 15 · Find unknown products**

```python
display(spark.sql("""
SELECT order_item_id, order_id, product_key, sales_amount
FROM gold.fact_sales_order_item
WHERE product_key = -1
"""))
```

**Expected:** one row: order line 8, order 1005, `product_key` -1, 800.00. The sale is kept and you can see that its product is missing.

### Step 7 — Load new data and a late product

The model must stay correct as the data changes. Decide which rows should be inserted, which should be updated, and which should stay as they are. Update the dimensions before the fact so each new lookup key is available when the sales lines are built.

| What changes | What the Gold load should do |
|---|---|
| Two new order lines arrive through a new channel | Add the channel to its dimension, insert two facts and update the one existing line whose order status changed. |
| The missing product arrives | Update the product key on the existing fact. Keep its 800.00 sales value. |
| The same Silver data is loaded again | Keep the same fact rows. The merge should report zero inserts and zero updates. |

```mermaid
flowchart LR
    A["Read current Silver tables"] --> B["Merge dimensions first"]
    B --> C{"Compare each line with Gold"}
    C -->|New item ID| D["Insert a fact row"]
    C -->|Changed values| E["Update the fact row"]
    C -->|Same values| F["Leave existing row as is"]
```

Cells **17–18** demonstrate inserts and an update. **Cell 19** repairs one lookup. **Cell 20** repeats the same data so you can check the result when values haven’t changed.

1. Add **Cell 16** and run it. It only defines the function.

**Cell 16 · The full Gold load**

```python
def load_gold():
    load_people_and_products()
    load_codes()
    load_fact()
```

2. Add **Cell 17** and run it **once**. Silver receives two new lines from a new channel, `STORE`. Order 1006 also changes from SHIPPED to DELIVERED.

**Cell 17 · New data arrives in Silver**

```python
new_lines = [
    (13, 1009, "2026-12-09", 101, 2, "PLACED", "STORE", "CARD", 2, 150),
    (14, 1009, "2026-12-09", 101, 4, "PLACED", "STORE", "CARD", 1, 100),
]
silver_lines(new_lines, "2026-12-09 09:00:00").write.mode("append").saveAsTable("dbo.silver_order_line")

spark.sql("""
UPDATE dbo.silver_order_line
SET order_status = 'DELIVERED', source_updated_at = TIMESTAMP'2026-12-09 09:00:00'
WHERE order_id = 1006
""")
print("Silver lines:", spark.table("dbo.silver_order_line").count())
```

**Expected:** `Silver lines: 14`.

3. Add **Cell 18** and run it.

**Cell 18 · Run the load**

```python
load_gold()
display(spark.table("gold.dim_channel").orderBy("channel_key"))
```

**Expected:** `rows: 14 | inserted: 2 | updated: 1`. `STORE` is added with key 3, and APP and WEB keep keys 1 and 2.

```mermaid
flowchart LR
    A["Variant 5 arrives in Silver"] --> B["Add Laptop Stand to Gold product"]
    B --> C["Find product key 5"]
    C --> D["Update order line 8 in Gold"]
```

The lookup now supplies a real product key for the existing fact row. The merge matches on the order item ID, so the **800.00 sale stays on the same line**.

4. Add **Cell 19** and run it. The missing product finally reaches Silver.

**Cell 19 · The late product arrives**

```python
(spark.createDataFrame([(5, "Laptop Stand", "Accessories")],
                       "variant_id int, product_name string, category string")
    .write.mode("append").saveAsTable("dbo.silver_product_master"))

load_gold()
```

**Expected:** `gold.dim_product rows: 6`, then `rows: 14 | inserted: 0 | updated: 1`.

| Order line 8 | Product key | Reporting category | Sales amount |
|---|---:|---|---:|
| Before the late product arrives | `-1` | Unknown | 800.00 |
| After **Cell 19** | `5` | Accessories | 800.00 |

The category changes while the value stays the same. Gold still has **14 lines and 7,900.00** across all categories.

5. Add **Cell 20** and run it. Nothing in Silver has changed since the last load.

**Cell 20 · Run again with nothing new**

```python
load_gold()
```

**Expected:** `rows: 14 | inserted: 0 | updated: 0`. Running the load twice adds no rows.

> [!NOTE]
> This load doesn't remove a fact row when a line is later deleted in Silver. A real pipeline needs a rule for that: delete the row, or mark it as cancelled.

### Step 8 — Check the result

First check the measures at the chosen grain. **Cell 21** compares the order-line count and sales value between Silver and Gold. Then **Cell 22** uses the date and product dimensions to group those same Gold sales rows into report categories.

1. Add **Cell 21** and run it.

**Cell 21 · Compare Silver and Gold**

```python
display(spark.sql("""
SELECT 'Silver' AS layer, COUNT(*) AS line_count, SUM(line_amount) AS sales
FROM dbo.silver_order_line
UNION ALL
SELECT 'Gold', COUNT(*), SUM(sales_amount)
FROM gold.fact_sales_order_item
"""))
display(spark.sql("SELECT COUNT(*) AS unknown_products FROM gold.fact_sales_order_item WHERE product_key = -1"))
```

**Expected:** both layers show **14** lines and **7900.00**. `unknown_products` is 0.

```mermaid
flowchart TD
    A["Gold sales fact"] --> B["Join Date for the month"]
    A --> C["Join Product for the category"]
    B --> D["Group by month and category"]
    C --> D
    D --> E["Check category totals equal 7900"]
```

The dimensions provide the labels. The amount you add comes from the fact table.

2. Add **Cell 22** and run it. It joins the fact to two dimensions.

**Cell 22 · Sales by month and category**

```python
display(spark.sql("""
SELECT d.month_name, p.category, SUM(f.sales_amount) AS sales
FROM gold.fact_sales_order_item f
JOIN gold.dim_date d ON f.order_date_key = d.date_key
JOIN gold.dim_product p ON f.product_key = p.product_key
GROUP BY d.month_name, p.category
ORDER BY p.category
"""))
```

**Expected:** December: Accessories 1400.00, Audio 3600.00, Computing 2900.00. They add up to 7900.00.

Both lookups in this report have a matching dimension row for every fact line. The dates are inside the lab’s calendar, and the product dimension includes the Unknown row for unresolved products.

### Start again

To repeat the lab, run **Cell 01**. It drops the Gold tables and writes the first Silver data again. Then run the cells in order. After a new Spark session, start at Cell 01, because the functions are defined in the cells.

## Design a Gold model for a new question

Start with the business question. Decide what one row represents, which values you can measure at that level and what you’ll group them by. Choose how to handle missing lookups and later changes. Then write down the source totals and row counts you’ll reconcile.

1. The business wants average delivery time by city. What should one fact row represent if delivery is measured for the whole order?
2. An order has two lines. What happens if you add its full payment amount to each line and sum the result?
3. A sale arrives before its customer details. How would you keep its value in a sales-by-city report? What should change when the customer arrives?

## FAQ

<details>
<summary><b>Why does the payment amount not belong in this fact table?</b></summary>

One payment covers a whole order, and one row here is one order line. Copying the amount onto both lines counts it twice. It needs a different grain, so it needs its own fact table.

</details>

<details>
<summary><b>Why not let the table create the keys with an identity column?</b></summary>

Support for identity columns differs between engines and table types. Assigning the keys in code works on any Delta table. It does need one writer at a time.

</details>

<details>
<summary><b>What does a report show for a sale with key -1?</b></summary>

It appears under `Unknown`, so the total stays correct. A team watches the number of `-1` rows and fixes the missing source data.

</details>

<details>
<summary><b>A customer moves to another city. What happens to old sales?</b></summary>

The dimension row is overwritten, so old sales now show under the new city. Keeping the old city requires a dimension that stores historical versions.

</details>

**Exam note.** DP-700 asks you to prepare data for loading into a dimensional model, and DP-600 asks you to implement a star schema in a lakehouse or warehouse. State the grain first. Then decide the measures and the dimensions.

## References

- [Fabric — Dimensional modeling: dimension tables](https://learn.microsoft.com/en-us/fabric/data-warehouse/dimensional-modeling-dimension-tables)
- [Fabric — Dimensional modeling: fact tables](https://learn.microsoft.com/en-us/fabric/data-warehouse/dimensional-modeling-fact-tables)
- [Power BI — Understand star schema](https://learn.microsoft.com/en-us/power-bi/guidance/star-schema)
- [Delta Lake — Upsert with merge](https://docs.delta.io/latest/delta-update.html)
