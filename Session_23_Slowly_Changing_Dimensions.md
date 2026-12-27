# Session 23 — Slowly Changing Dimensions

**60 minutes · Lakehouse · Notebook · PySpark · Delta `MERGE`**

## Asha moved. Did her old purchases move too?

Asha lived in **Pune** and bought from eComSphere there. Then she moved to **Bengaluru**. The team updated her city, and the sales-by-city report changed for orders she had placed before the move.

| Sales by city, same 12 order lines | Before the update | After the update |
|---|---:|---:|
| Pune | 4,150.00 | 2,000.00 |
| Bengaluru | — | 2,150.00 |

No sale was added or removed. **Which city should a report show for a sale made before the move?** For this business, it is the city the customer lived in on the order date. Your Gold model has to remember that.

## Why keep history?

A **dimension** describes a sale: who bought, what they bought, which category it belongs to. Those descriptions change slowly. A customer moves, or a product is placed in another category.

For each column that can change, you choose what old sales should show.

| Choice | What happens on a change | Old sales show | Use it for |
|---|---|---|---|
| **Type 1** | Overwrite the value | The new value | A corrected name |
| **Type 2** | Close the old row and add a new row | The value that applied at the time | City, product category |

This is called a **slowly changing dimension**, or **SCD**. One dimension table can use both types.

## What you will build

| Gold table | What it holds | History |
|---|---|---|
| `gold.dim_customer` | One row for each **version** of a customer | Type 2 for `city`, Type 1 for `full_name` |
| `gold.dim_product` | One row for each version of a product | Type 2 for `category`, Type 1 for `product_name` |
| `gold.fact_sales_order_item` | One row for each order line, pointing to the right versions | — |

```mermaid
flowchart LR
    S["Silver: current customer and product"] --> L["One Type 2 loader"]
    L --> D["Dimensions with versions"]
    O["Silver order lines"] --> F["Fact: find the version by order date"]
    D --> F
    F --> R["Reports keep history"]
```

This lab keeps only the two dimensions that need history. The date and code dimensions of a full sales star don't change here.

## Session agenda

| Time | Design question | What the exercise shows |
|---|---|---|
| 0–5 min | **What should an old sale show after a change?** | Predict the city report after Asha moves. |
| 5–15 min | **Why not overwrite, or just add a row?** | [Steps 1–3](#step-1--create-the-silver-tables) · One choice moves old sales. The other counts them twice. |
| 15–30 min | **How do we know when each value applied?** | [Step 4](#step-4--build-the-type-2-loader) · Add validity dates and load the first versions. |
| 30–37 min | **Which version does a sale belong to?** | [Step 5](#step-5--point-each-sale-at-a-version) · Look up by order date. |
| 37–46 min | **What happens when something changes?** | [Step 6](#step-6--load-a-move-and-a-category-change) · Old sales stay, new sales follow. |
| 46–54 min | **What if we hear about a change late?** | [Step 7](#step-7--load-a-late-change) · Split a version and repair two sales. |
| 54–60 min | **Can we trust the model?** | [Step 8](#step-8--prove-it) · Rerun, check the dates and reconcile. |

## What you need

- A Fabric workspace on an active Trial or paid capacity, where you can create items.
- Nothing from earlier sessions. Step 1 creates all the data.

Run every code block in one notebook. Add one new cell for each block, in the order shown.

## Exercise

### Step 1 — Create the Silver tables

Start with sales that are all from before any change. The total is your baseline: history must never add, drop or repeat money.

| Silver table | One row for each | Rows |
|---|---|---:|
| `dbo.silver_order_line` | Order line (`order_item_id`) | 12 |
| `dbo.silver_customer_profile` | Customer, **current values only** | 4 |
| `dbo.silver_product_master` | Product variant, **current values only** | 5 |

The `updated_on` column is the date from which a row’s current values apply.

1. In your workspace, select **+ New item**, then search for and select **Lakehouse**. Name it `lh_ecomsphere_s23`, leave **Lakehouse schemas** selected, and select **Create**.
2. On the ribbon, select **Open notebook → New notebook**. Rename it `nb_s23_scd`.
3. Add **Cell 01** and run it. It removes Gold tables from an earlier try and writes the three Silver tables.

**Cell 01 · Create the Silver tables**

```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark.sql("CREATE SCHEMA IF NOT EXISTS gold")
for t in ["fact_sales_order_item", "dim_customer", "dim_product"]:
    spark.sql(f"DROP TABLE IF EXISTS gold.{t}")

def rows_with_date(rows, schema, date_column):
    return spark.createDataFrame(rows, schema).withColumn(date_column, F.to_date(date_column))

def save(table, df):
    df.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(table)

customer_schema = "customer_id int, full_name string, city string, updated_on string"
save("dbo.silver_customer_profile", rows_with_date(
    [(101, "Asha", "Pune", "2026-11-01"), (102, "Ravi", "Mumbai", "2026-11-01"),
     (103, "Meera", "Delhi", "2026-11-01"), (104, "John", "Pune", "2026-11-01")],
    customer_schema, "updated_on"))

save("dbo.silver_product_master", rows_with_date(
    [(1, "Mechanical Keyboard", "Computing", "2026-11-01"), (2, "Wireless Mouse", "Computing", "2026-11-01"),
     (3, "Headphones", "Audio", "2026-11-01"), (4, "USB Cable", "Accessories", "2026-11-01"),
     (5, "Laptop Stand", "Accessories", "2026-11-01")],
    "variant_id int, product_name string, category string, updated_on string", "updated_on"))

def silver_lines(rows):
    schema = ("order_item_id int, order_id int, order_date string, customer_id int, "
              "variant_id int, quantity int, unit_price int")
    return (rows_with_date(rows, schema, "order_date")
        .withColumn("line_amount", (F.col("quantity") * F.col("unit_price")).cast("decimal(14,2)")))

save("dbo.silver_order_line", silver_lines([
    (1, 1001, "2026-12-01", 101, 1, 1, 500), (2, 1001, "2026-12-01", 101, 2, 2, 150),
    (3, 1002, "2026-12-02", 102, 3, 1, 1200), (4, 1003, "2026-12-03", 103, 4, 3, 100),
    (5, 1003, "2026-12-03", 103, 1, 1, 500), (6, 1004, "2026-12-04", 101, 2, 1, 150),
    (7, 1004, "2026-12-04", 101, 3, 1, 1200), (8, 1005, "2026-12-05", 104, 5, 2, 400),
    (9, 1006, "2026-12-06", 102, 4, 2, 100), (10, 1007, "2026-12-07", 103, 1, 2, 500),
    (11, 1007, "2026-12-07", 103, 2, 1, 150), (12, 1008, "2026-12-08", 104, 3, 1, 1200)]))
print("Silver tables are ready")
```

4. Add **Cell 02** and run it. It defines a city report that works with any customer list, then runs it with today’s customers.

**Cell 02 · Sales by city today**

```python
def city_report(customers):
    return (spark.table("dbo.silver_order_line")
        .join(customers, "customer_id", "left")
        .groupBy("city")
        .agg(F.count("*").alias("line_count"), F.sum("line_amount").alias("sales"))
        .orderBy("city"))

customers = spark.table("dbo.silver_customer_profile")
display(city_report(customers))
```

**Expected:** Delhi 1950.00, Mumbai 1400.00, Pune 4150.00. That is 12 lines and **7,500.00**.

### Step 2 — Overwrite the city

Try the simple choice first. Cells 03 and 04 work on copies in memory, so no table changes.

1. Add **Cell 03** and run it. It gives Asha the new city and runs the same report.

**Cell 03 · Type 1: overwrite**

```python
moved = customers.withColumn("city",
    F.when(F.col("customer_id") == 101, "Bengaluru").otherwise(F.col("city")))

display(city_report(moved))
```

**Expected:** Bengaluru 2150.00, Delhi 1950.00, Mumbai 1400.00, Pune 2000.00. The total is still 7500.00, but Asha’s four old lines now count for Bengaluru.

A total check can’t catch this. The money is all there, in the wrong city.

### Step 3 — Keep both rows

So keep the old row and add the new one.

1. Add **Cell 04** and run it. Asha now has two rows, and the report joins on `customer_id`.

**Cell 04 · Add a second row**

```python
two_rows = customers.unionByName(moved.where("customer_id = 101"))
report = city_report(two_rows)
display(report)
display(report.agg(F.sum("line_count").alias("line_count"), F.sum("sales").alias("sales")))
```

**Expected:** **16 lines** and **9,650.00**. Each of Asha’s four lines matched both of her rows.

```mermaid
flowchart LR
    L["One sale by customer 101"] --> A["Row: Asha, Pune"]
    L --> B["Row: Asha, Bengaluru"]
    A --> X["Sale counted twice"]
    B --> X
```

**Design decision:** keep both rows, give each its own Gold key, and record **when** each one applied. A sale then points to exactly one of them.

### Step 4 — Build the Type 2 loader

#### Read a versioned dimension

A **surrogate key** is the identifier Gold gives a row. With history, it identifies one **version**. The source ID, such as `customer_id`, repeats across versions.

| `customer_key` | `customer_id` | `city` | `valid_from` | `valid_to` | `is_current` |
|---:|---:|---|---|---|---|
| 1 | 101 | Pune | 1900-01-01 | 2026-12-09 | false |
| 5 | 101 | Bengaluru | 2026-12-09 | 9999-12-31 | true |

This is what Asha’s rows will look like after Step 6.

- A version applies from `valid_from` up to, **but not including**, `valid_to`. A sale on 9 December gets Bengaluru.
- `9999-12-31` means “no end yet”.
- The first version starts at `1900-01-01`, so that every older sale finds it.

#### How a fact points to a version

One customer can have several dimension rows with the same `customer_id`. Each version has its own `customer_key`. The fact stores the key of the specific version that described the sale. The product relationship works the same way.

```mermaid
erDiagram
    direction TB
    dim_customer ||..o{ fact_sales_order_item : "customer_key"
    dim_product ||..o{ fact_sales_order_item : "product_key"
    dim_customer {
        int customer_key PK
        int customer_id "Source ID"
        string city
        date valid_from
        date valid_to
        boolean is_current
    }
    dim_product {
        int product_key PK
        int variant_id "Source ID"
        string category
        date valid_from
        date valid_to
        boolean is_current
    }
    fact_sales_order_item {
        int order_item_id PK
        date order_date
        int customer_key FK
        int product_key FK
        decimal sales_amount
    }
```

The diagram shows the columns used to explain the version relationships. Each fact references one version in each dimension.

#### One rule for every change

A change arrives as “from this date, the value is this”. The loader finds the version that applied on that date.

```mermaid
flowchart TB
    C["Change: ID, new values, date"] --> Q{"ID in the dimension?"}
    Q -->|No| N["Add the first version"]
    Q -->|Yes| V["Find the version covering that date"]
    V --> D{"Tracked value differs?"}
    D -->|No| K["Keep it"]
    D -->|Yes| S["End it on the date and add a new version after it"]
```

The new version takes over the old end date. For a normal change, that end date is `9999-12-31`, so the new version becomes current. Step 7 shows why covering the **date** matters.

1. Add **Cell 05** and run it. It defines the loader for both dimensions. It has no output.

**Cell 05 · The Type 2 loader**

```python
START = F.lit("1900-01-01").cast("date")
END = F.lit("9999-12-31").cast("date")

def load_scd2(table, key, natural, changes, tracked):
    attributes = [c for c in changes.columns if c not in (natural, "updated_on")]
    assert changes.count() == changes.select(natural).distinct().count(), "One change per ID in each load"

    # First run only: create the table with its unknown row
    if not spark.catalog.tableExists(table):
        unknown = ([F.lit(-1).alias(key), F.lit(-1).alias(natural)]
            + [F.lit("Unknown").alias(c) for c in attributes]
            + [START.alias("valid_from"), END.alias("valid_to"), F.lit(True).alias("is_current")])
        spark.range(1).select(*unknown).write.saveAsTable(table)

    dim = spark.table(table)
    incoming = changes.select(natural, "updated_on", *[F.col(c).alias(f"new_{c}") for c in attributes])

    # The version that covers the change date, where a tracked value differs
    split = (dim.join(incoming, natural)
        .where("updated_on >= valid_from AND updated_on < valid_to")
        .where(" OR ".join(f"NOT ({c} <=> new_{c})" for c in tracked)))
    assert split.where("updated_on = valid_from").count() == 0, "Two values for the same date"

    closed = (split.withColumn("valid_to", F.col("updated_on"))
        .withColumn("is_current", F.lit(False)).select(dim.columns))
    next_version = split.select(natural, *[F.col(f"new_{c}").alias(c) for c in attributes],
        F.col("updated_on").alias("valid_from"), "valid_to", "is_current")
    first_version = changes.join(dim, natural, "left_anti").select(natural, *attributes,
        START.alias("valid_from"), END.alias("valid_to"), F.lit(True).alias("is_current"))

    last_key = max(dim.agg(F.max(key)).first()[0], 0)
    added = (next_version.unionByName(first_version)
        .withColumn(key, (F.lit(last_key) + F.row_number().over(Window.orderBy(natural))).cast("int"))
        .select(dim.columns))

    # One MERGE closes old versions and adds new ones together
    closed.unionByName(added).createOrReplaceTempView("dim_changes")
    spark.sql(f"""MERGE INTO {table} t USING dim_changes s ON t.{key} = s.{key}
        WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")

    # Type 1 columns: overwrite them on every version
    type1 = [c for c in attributes if c not in tracked]
    if type1:
        (spark.table(table).join(incoming, natural)
            .where("is_current AND updated_on >= valid_from")
            .select(natural, *[f"new_{c}" for c in type1])
            .createOrReplaceTempView("dim_latest"))
        differs = " OR ".join(f"NOT (t.{c} <=> s.new_{c})" for c in type1)
        assignments = ", ".join(f"t.{c} = s.new_{c}" for c in type1)
        spark.sql(f"""MERGE INTO {table} t USING dim_latest s ON t.{natural} = s.{natural}
            WHEN MATCHED AND ({differs}) THEN UPDATE SET {assignments}""")
    print(table, "rows:", spark.table(table).count())
```

<details>
<summary><b>How the function works</b></summary>

- `split` holds only the versions that must change. Unchanged data gives no rows, so a rerun writes no new version.
- `closed` is the old version with a new end date. `next_version` starts on that date.
- A single `MERGE` applies both. A reader never sees Asha with no current row.
- Keys are numbered after the largest existing key. This is safe when one run writes the dimension at a time.
- The function stops if one ID has two changes in a load, or two values for one date. It doesn’t guess which is right.

</details>

2. Add **Cell 06** and run it. The `tracked` list names the Type 2 columns.

**Cell 06 · Load the first versions**

```python
def load_dimensions():
    load_scd2("gold.dim_customer", "customer_key", "customer_id",
              spark.table("dbo.silver_customer_profile"), tracked=["city"])
    load_scd2("gold.dim_product", "product_key", "variant_id",
              spark.table("dbo.silver_product_master"), tracked=["category"])

load_dimensions()
```

**Expected:** `gold.dim_customer rows: 5` and `gold.dim_product rows: 6`. Each has one version per record and the unknown row.

3. Add **Cell 07** and run it.

**Cell 07 · Look at the customer versions**

```python
display(spark.table("gold.dim_customer").orderBy("customer_id", "valid_from"))
```

**Expected:** every row runs from 1900-01-01 to 9999-12-31 with `is_current` true. Asha has `customer_key` 1.

### Step 5 — Point each sale at a version

The fact needs the version that applied on the **order date**. So the lookup uses the source ID **and** the date range.

```mermaid
flowchart LR
    A["Find versions for customer 101"] --> D{"Which order date?"}
    D -->|8 December| P["Pune version: key 1"]
    D -->|9 December| B["Bengaluru version: key 5"]
    P --> F["Save the matching key in the fact"]
    B --> F
```

This example previews Asha’s two versions after Step 6, before the late correction in Step 7. The Pune version ends **before 9 December starts**. The Bengaluru version starts on **9 December**, so a sale on that date uses key `5`.

1. Add **Cell 08** and run it. It defines the fact build and load.

**Cell 08 · Build and merge the fact**

```python
def build_fact():
    lines = spark.table("dbo.silver_order_line")
    fact = lines
    for name, natural in [("customer", "customer_id"), ("product", "variant_id")]:
        dim = spark.table(f"gold.dim_{name}").select(
            F.col(natural).alias("dim_id"), f"{name}_key", "valid_from", "valid_to")
        same_version = F.expr(f"{natural} = dim_id AND order_date >= valid_from AND order_date < valid_to")
        fact = fact.join(dim, same_version, "left").drop("dim_id", "valid_from", "valid_to")

    fact = fact.select("order_item_id", "order_id", "order_date",
        F.coalesce("customer_key", F.lit(-1)).alias("customer_key"),
        F.coalesce("product_key", F.lit(-1)).alias("product_key"),
        "quantity", F.col("line_amount").alias("sales_amount"))

    # Grain check: a lookup must never add or remove a line
    assert fact.count() == lines.count() == fact.select("order_item_id").distinct().count()
    return fact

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
```

2. Add **Cell 09** and run it.

**Cell 09 · Load the fact**

```python
load_fact()
```

**Expected:** `rows: 12 | inserted: 12 | updated: 0`.

3. Add **Cell 10** and run it. These two reports join the fact to the dimensions on the **Gold key**.

**Cell 10 · Reports from Gold**

```python
def gold_report(name, column):
    display(spark.sql(f"""
    SELECT d.{column}, COUNT(*) AS line_count, SUM(f.sales_amount) AS sales
    FROM gold.fact_sales_order_item f
    JOIN gold.dim_{name} d ON f.{name}_key = d.{name}_key
    GROUP BY d.{column}
    ORDER BY d.{column}
    """))

gold_report("customer", "city")
gold_report("product", "category")
```

**Expected:**

| City | Sales | | Category | Sales |
|---|---:|---|---|---:|
| Delhi | 1950.00 | | Accessories | 1300.00 |
| Mumbai | 1400.00 | | Audio | 3600.00 |
| Pune | 4150.00 | | Computing | 2600.00 |

The join uses one key, so no date condition is needed in a report. The date logic runs once, in the load.

### Step 6 — Load a move and a category change

On **9 December**, three things change in Silver, and Asha places a new order.

| Change | Column type | What should happen |
|---|---|---|
| Asha moves to Bengaluru | Type 2 | New version. Old sales stay in Pune. |
| Headphones move from Audio to Accessories | Type 2 | New version. Old sales stay in Audio. |
| Meera’s name becomes Meera Nair | Type 1 | Same version, new name. |
| Order 1009: a mouse line and a headphones line | New sales | They use the new versions. |

```mermaid
flowchart TB
    A["Two customer changes arrive in Silver"] --> C["Asha changes city"]
    A --> N["Meera corrects her name"]
    C --> S["Type 2: keep Pune key 1 and add Bengaluru key 5"]
    N --> U["Type 1: write Meera Nair and keep key 3"]
```

Both changes update the customer dimension. Only the change to the tracked field, `city`, adds a version.

1. Add **Cell 11** and run it **once**.

**Cell 11 · Changes arrive in Silver**

```python
spark.sql("""UPDATE dbo.silver_customer_profile
SET city = 'Bengaluru', updated_on = DATE'2026-12-09' WHERE customer_id = 101""")
spark.sql("""UPDATE dbo.silver_customer_profile
SET full_name = 'Meera Nair', updated_on = DATE'2026-12-09' WHERE customer_id = 103""")
spark.sql("""UPDATE dbo.silver_product_master
SET category = 'Accessories', updated_on = DATE'2026-12-09' WHERE variant_id = 3""")

(silver_lines([(13, 1009, "2026-12-09", 101, 2, 2, 150), (14, 1009, "2026-12-09", 101, 3, 1, 1200)])
    .write.mode("append").saveAsTable("dbo.silver_order_line"))
print("Silver lines:", spark.table("dbo.silver_order_line").count())
```

**Expected:** `Silver lines: 14`.

2. Add **Cell 12** and run it. Dimensions load first, so the new keys exist when the fact looks them up.

**Cell 12 · Run the load**

```python
load_dimensions()
load_fact()
```

**Expected:** `gold.dim_customer rows: 6`, `gold.dim_product rows: 7`, then `rows: 14 | inserted: 2 | updated: 0`. No old fact row changed.

3. Add **Cell 13** and run it.

**Cell 13 · See the versions**

```python
display(spark.table("gold.dim_customer").where("customer_id IN (101, 103)")
    .orderBy("customer_id", "valid_from"))
display(spark.table("gold.dim_product").where("variant_id = 3").orderBy("valid_from"))
```

**Expected:**

| Record | Key | Value | Valid from → to | Current |
|---|---:|---|---|---|
| Asha | 1 | Pune | 1900-01-01 → 2026-12-09 | false |
| Asha | 5 | Bengaluru | 2026-12-09 → 9999-12-31 | true |
| Meera Nair | 3 | Delhi | 1900-01-01 → 9999-12-31 | true |
| Headphones | 3 | Audio | 1900-01-01 → 2026-12-09 | false |
| Headphones | 6 | Accessories | 2026-12-09 → 9999-12-31 | true |

4. Add **Cell 14** and run it.

**Cell 14 · Reports after the change**

```python
gold_report("customer", "city")
gold_report("product", "category")
```

**Expected:** the total is now **9,000.00**.

| City | Sales | | Category | Sales |
|---|---:|---|---|---:|
| Bengaluru | 1500.00 | | Accessories | 2500.00 |
| Delhi | 1950.00 | | Audio | 3600.00 |
| Mumbai | 1400.00 | | Computing | 2900.00 |
| Pune | 4150.00 | | | |

Pune and Audio kept their old sales. With an overwrite, all of Asha’s 3,650.00 would show under Bengaluru.

### Step 7 — Load a late change

A new record reaches the team: Asha had actually moved to **Hyderabad on 4 December**, before moving on to Bengaluru. The model has already loaded the later move.

```mermaid
flowchart LR
    subgraph Now
        A["Pune: up to 9 Dec"] --> B["Bengaluru: from 9 Dec"]
    end
    subgraph Needed
        C["Pune: up to 4 Dec"] --> D["Hyderabad: 4 to 9 Dec"] --> E["Bengaluru: from 9 Dec"]
    end
```

A loader that compares a change with the **current** row would end Bengaluru on 4 December, before it started. Yours looks for the version that covers **4 December**, which is Pune.

Silver keeps only the current city, so this older value comes as a separate change record. In a full pipeline, such records come from the change history kept in Bronze.

1. Add **Cell 15** and run it.

**Cell 15 · Load the late record**

```python
late = rows_with_date([(101, "Asha", "Hyderabad", "2026-12-04")], customer_schema, "updated_on")

load_scd2("gold.dim_customer", "customer_key", "customer_id", late, tracked=["city"])
display(spark.table("gold.dim_customer").where("customer_id = 101").orderBy("valid_from"))
```

**Expected:** `rows: 7`, and three versions of Asha.

| Key | City | Valid from → to | Current |
|---:|---|---|---|
| 1 | Pune | 1900-01-01 → 2026-12-04 | false |
| 6 | Hyderabad | 2026-12-04 → 2026-12-09 | false |
| 5 | Bengaluru | 2026-12-09 → 9999-12-31 | true |

Keys show the order of arrival. Dates show the order of events.

The dimension is right, but two sales dated 4 December still point to key `1`. The fact load has to run again.

```mermaid
flowchart LR
    A["Lines 6 and 7: 4 December"] -->|Before Cell 16| P["Key 1: Pune"]
    A --> F["Look up the date again"]
    F -->|After Cell 16| H["Key 6: Hyderabad"]
```

The sales amounts and order line IDs stay the same. The two customer keys change because the corrected date range now matches Hyderabad.

2. Add **Cell 16** and run it.

**Cell 16 · Repoint the affected sales**

```python
load_fact()
gold_report("customer", "city")
```

**Expected:** `rows: 14 | inserted: 0 | updated: 2`. Order lines 6 and 7 move to Hyderabad.

| City | Sales |
|---|---:|
| Bengaluru | 1500.00 |
| Delhi | 1950.00 |
| Hyderabad | 1350.00 |
| Mumbai | 1400.00 |
| Pune | 2800.00 |

**Design decision:** a late change updates the dimension and then the facts it affects. Reports for that period change, because they were wrong before. Tell the report owners when that happens.

> [!NOTE]
> This lab rebuilds the lookup for every sales line, and `MERGE` updates only what differs. On a large table, limit the rebuild to the affected IDs and dates.

### Step 8 — Prove it

1. Add **Cell 17** and run it. Silver has not changed since the last load.

**Cell 17 · Run again with nothing new**

```python
load_dimensions()
load_fact()
```

**Expected:** `gold.dim_customer rows: 7`, `gold.dim_product rows: 7` and `rows: 14 | inserted: 0 | updated: 0`. The late Hyderabad version is still there.

2. Add **Cell 18** and run it. It checks the validity dates in both dimensions.

**Cell 18 · Check the versions**

```python
for name, natural in [("customer", "customer_id"), ("product", "variant_id")]:
    display(spark.sql(f"""
    SELECT '{name}' AS dimension,
           SUM(date_breaks) AS gaps_or_overlaps,
           COUNT_IF(current_rows <> 1) AS ids_with_wrong_current_rows
    FROM (SELECT {natural},
                 COUNT_IF(next_from IS NOT NULL AND valid_to <> next_from) AS date_breaks,
                 COUNT_IF(is_current) AS current_rows
          FROM (SELECT {natural}, valid_to, is_current,
                       LEAD(valid_from) OVER (PARTITION BY {natural} ORDER BY valid_from) AS next_from
                FROM gold.dim_{name})
          GROUP BY {natural})
    """))
```

**Expected:** `0` in both check columns for both dimensions. Each version ends where the next one starts, and every ID has exactly one current row.

3. Add **Cell 19** and run it.

**Cell 19 · Compare Silver and Gold**

```python
display(spark.sql("""
SELECT 'Silver' AS layer, COUNT(*) AS line_count, SUM(line_amount) AS sales
FROM dbo.silver_order_line
UNION ALL
SELECT 'Gold', COUNT(*), SUM(sales_amount)
FROM gold.fact_sales_order_item
"""))
```

**Expected:** both layers show **14** lines and **9000.00**.

### Start again

To repeat the lab, run **Cell 01**, then the other cells in order. After a new Spark session, start at Cell 01, because the functions are defined in the cells.

## Design history for a new question

Ask one thing of each column: **when this changes, what should an old record show?** Then choose Type 1 or Type 2, decide which date the change applies from, and write down how you’ll check the versions.

1. A seller’s phone number changes. Which type would you use, and why?
2. A report needs all of Asha’s sales under the city she lives in **today**. The fact points to old versions. How would you get there?
3. A change is dated before the first version you loaded. Which row does the loader split?

## FAQ

<details>
<summary><b>How do I report by the customer's current city?</b></summary>

Join the fact to the dimension on `customer_key`. Then join the dimension to itself on `customer_id`, keeping the row where `is_current` is true, and group by that row's city. Type 2 keeps both views possible.

</details>

<details>
<summary><b>Why not look up the current row when loading the fact?</b></summary>

It works only when every sale is loaded before the customer changes again. A late sale or a rebuild would get the wrong version. The date range gives the same answer every time.

</details>

<details>
<summary><b>What if the value changes twice on one day?</b></summary>

The validity columns here are dates, so only one value per day fits. The loader stops with “Two values for the same date”. A team that needs both uses timestamps.

</details>

<details>
<summary><b>Should every column be Type 2?</b></summary>

No. Each tracked column adds rows whenever it changes. Keep history only where a report needs the old value.

</details>

**Exam note.** For DP-700, know how to prepare data for a dimensional model. The quick rule: **Type 1 overwrites, Type 2 adds a version**, and a Type 2 fact points to the version’s surrogate key.

## References

- [Fabric — Dimensional modeling: dimension tables](https://learn.microsoft.com/en-us/fabric/data-warehouse/dimensional-modeling-dimension-tables)
- [Fabric — Dimensional modeling: load tables](https://learn.microsoft.com/en-us/fabric/data-warehouse/dimensional-modeling-load-tables)
- [Delta Lake — Upsert with merge](https://docs.delta.io/latest/delta-update.html)
