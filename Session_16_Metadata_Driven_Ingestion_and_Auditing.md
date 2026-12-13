# Session 16 — Metadata-Driven Ingestion and Auditing

**60 minutes · Azure Database for MySQL · Fabric pipeline · Lakehouse · Notebook · SQL analytics endpoint**

## Today at a glance

**The problem**

- eComSphere keeps its data in 12 MySQL tables.
- One pipeline per table means 12 pipelines to build.
- Every time a rule changes, you edit all 12.

**What you build**

- One pipeline that loads every table marked **on** in a control table. A control table is a list that tells the pipeline what to do.
- An audit table. After each run it holds one row per table that shows what the run did.

**What you will see**

| Run | Tables loaded | Result |
|---|---:|---|
| Run 1 | 4 | 33 rows loaded |
| One `UPDATE` | | Switches on the other 8 tables. The pipeline doesn't change. |
| Run 2 | 12 | 59 rows loaded, 49 of them new versions |

**Three approaches, one after the other**

| Approach | Pipelines to build | To change a rule | What it still can't do |
|---|---:|---|---|
| **1. One pipeline per table.** You don't build this today. | 12 | Edit 12 pipelines | Nothing is shared, so every change costs 12 edits. |
| **2. One pipeline and a control table.** Steps 2–11. | 1 | Edit 1 row | Show how many rows each table loaded. |
| **3. Add an audit table.** Steps 12–14. | 1 | Edit 1 row | Record a table that failed. Session 17 adds that. |

| Time | What you do | Section |
|---|---|---|
| 0–5 min | Read the plan and the words you will see | [What you will build](#what-you-will-build) |
| 5–10 min | Seed the 12 source tables and create the control tables | [Steps 1–2](#step-1--seed-the-12-source-tables) |
| 10–17 min | Create the two notebooks | [Steps 3–4](#step-3--create-the-plan-notebook) |
| 17–30 min | Build the pipeline | [Steps 5–10](#step-5--create-the-pipeline-and-read-the-run-plan) |
| 30–36 min | Run 1: load four tables | [Step 11](#step-11--run-1-load-four-tables) |
| 36–41 min | Add the audit and switch on the other eight tables | [Steps 12–13](#step-12--add-the-audit-to-the-finish-notebook) |
| 41–52 min | Run 2: load all 12 tables and read the audit | [Step 14](#step-14--run-2-load-all-12-tables) |
| 52–60 min | Recall questions and FAQ | [Check your understanding](#check-your-understanding) |

## What you will build

| Object | What it is | Why it exists |
|---|---|---|
| `lh_ecomsphere_s16` | A Lakehouse | One place that the notebooks and the pipeline all read and write |
| `meta.pipeline_config` | The **control table**. One row per source table: where it comes from, where it goes, the columns to hash, the overlap, and an on/off switch | The one place you edit to change what loads |
| `meta.cdc_watermark` | The **watermark table**. One row per source table | Remembers how far each table has been loaded. The pipeline changes it, not you. |
| `meta.run_plan` | The **run plan**: today's list of tables to load | A pipeline can read a list but can't join two tables, so a notebook joins them |
| `nb_s16_setup`, `nb_s16_plan`, `nb_s16_finish` | Three notebooks | Create the control tables, build the run plan, and move the watermarks and write the audit |
| `pl_s16_ingest_mysql` | The pipeline | Builds the run plan, copies each table, then runs the finish notebook |
| `dbo.bronze_*` | One Bronze table per source table | Keeps every row version exactly as it arrived |
| `governance.pipeline_run_audit` | The **audit table** | A permanent record of what each run did, one row per table |

| Term | What it means |
|---|---|
| **Metadata-driven** | The pipeline reads what to load from tables, not from values typed into activities. |
| **Watermark** | The `updated_at` time up to which a table is already loaded. |
| **Overlap** | Each run reads a few minutes again, in case a row was committed late. The repeats are expected. |
| **Window** | The range of `updated_at` values one run reads. It starts at the watermark minus the overlap. It ends at the newest `updated_at` in the table. |
| **`record_hash`** | A fingerprint of a row's values. If any value changes, the fingerprint changes. |
| **New version** | A Bronze row whose `record_hash` Bronze has never received before. A repeat from an overlap is not a new version. |
| **ForEach** | An activity that repeats the activities inside it once for each item in a list. |

```mermaid
flowchart LR
    A["meta.pipeline_config<br/>which tables, which rules"] --> C["nb_s16_plan<br/>builds the run plan"]
    B["meta.cdc_watermark<br/>where each table stopped"] --> C
    C --> D["meta.run_plan<br/>today's list"]
    D --> E["foreach_table<br/>one copy per table"]
    E --> F["dbo.bronze_* tables"]
    E --> G["nb_s16_finish<br/>moves watermarks,<br/>writes the audit"]
    G --> B
    G --> H["governance.pipeline_run_audit"]
```

<details>
<summary><b>If you took Session 15: what changed</b></summary>

- The change column is now `updated_at`, the name in the eComSphere contract. In Session 15 it was `last_modified`.
- `overlap_minutes` moved from the watermark table to the control table. It's a setting you choose. The watermark table now holds only state that the pipeline changes.
- The copy query is the same idea: `cdc_op`, `record_hash`, and an upper bound. It now takes the table name and the lower bound from the run plan.
- The watermark moves in the finish notebook, after all tables are copied. Each Bronze row carries the upper bound its copy used, and the notebook reads it back.

</details>

## What you need

| Item | Value in this lesson | Where you get it |
|---|---|---|
| Fabric workspace | A workspace on an active Trial or paid capacity | Your own workspace, or the class workspace |
| MySQL server | The full host name, such as `<server-name>.mysql.database.azure.com` | The database owner |
| Copy login | `fabric_reader_s13` and its password, with `SELECT` on every table in `ecomsphere` | The database owner. Step 1 creates it on a new server and widens the grant on an existing one. |
| MySQL connection in Fabric | An **Azure Database for MySQL** connection that uses the copy login | Step 7 selects it, or creates it if you don't have one |

| Role | What they do today |
|---|---|
| **Database owner** | Creates the 12 tables and, between your runs, changes three rows |
| **Copy login** | Reads the 12 tables for Fabric. It can't change data. |

Every Fabric item today is new. Nothing from an earlier session is needed.

---

## Exercise

### Step 1 — Seed the 12 source tables

**Who:** the database owner, once for the whole class. Learners go to [Step 2](#step-2--create-the-lakehouse-and-the-control-tables).  
**Starting state:** an empty `ecomsphere` database, or one with an old `orders` table. The script replaces all 12 tables.  
**Why:** the pipeline needs 12 source tables to load. Each has `updated_at`, which MySQL sets on every change, and `is_deleted`, a flag that starts as false.

1. Sign in to the server as the admin user.
2. Open the script below and run it. It creates the 12 tables and fills them with 79 rows.

<details>
<summary><b>Seed script: 12 tables, 79 rows</b></summary>

```sql
CREATE DATABASE IF NOT EXISTS ecomsphere;
USE ecomsphere;

DROP TABLE IF EXISTS brand, category, warehouse, customer, customer_address, product,
                     product_variant, inventory_level, orders, order_item, payment, shipment;

CREATE TABLE brand (
    brand_id INT NOT NULL PRIMARY KEY,
    brand_name VARCHAR(50) NOT NULL,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE category (
    category_id INT NOT NULL PRIMARY KEY,
    category_name VARCHAR(50) NOT NULL,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE warehouse (
    warehouse_id INT NOT NULL PRIMARY KEY,
    warehouse_name VARCHAR(50) NOT NULL,
    city VARCHAR(50) NOT NULL,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE customer (
    customer_id INT NOT NULL PRIMARY KEY,
    full_name VARCHAR(80) NOT NULL,
    email VARCHAR(80) NOT NULL,
    city VARCHAR(50) NOT NULL,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE customer_address (
    address_id INT NOT NULL PRIMARY KEY,
    customer_id INT NOT NULL,
    address_type VARCHAR(20) NOT NULL,
    city VARCHAR(50) NOT NULL,
    postal_code VARCHAR(10) NOT NULL,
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

CREATE TABLE product_variant (
    variant_id INT NOT NULL PRIMARY KEY,
    product_id INT NOT NULL,
    sku VARCHAR(30) NOT NULL,
    color VARCHAR(20) NOT NULL,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE inventory_level (
    inventory_id INT NOT NULL PRIMARY KEY,
    variant_id INT NOT NULL,
    warehouse_id INT NOT NULL,
    quantity_on_hand INT NOT NULL,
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

CREATE TABLE order_item (
    order_item_id INT NOT NULL PRIMARY KEY,
    order_id INT NOT NULL,
    variant_id INT NOT NULL,
    quantity INT NOT NULL,
    unit_price DECIMAL(12,2) NOT NULL,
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

INSERT INTO brand (brand_id, brand_name, updated_at) VALUES
    (1, 'Northtrail',   '2026-12-09 09:00:00'),
    (2, 'Urban Thread', '2026-12-09 09:01:00'),
    (3, 'Peak Gear',    '2026-12-09 09:02:00');

INSERT INTO category (category_id, category_name, updated_at) VALUES
    (10, 'Footwear',    '2026-12-09 09:00:00'),
    (20, 'Apparel',     '2026-12-09 09:01:00'),
    (30, 'Accessories', '2026-12-09 09:02:00');

INSERT INTO warehouse (warehouse_id, warehouse_name, city, updated_at) VALUES
    (1, 'Pune Hub',  'Pune',  '2026-12-09 09:00:00'),
    (2, 'Delhi Hub', 'Delhi', '2026-12-09 09:01:00');

INSERT INTO customer (customer_id, full_name, email, city, updated_at) VALUES
    (201, 'Asha Rao',     'asha.rao@example.com',     'Pune',      '2026-12-09 09:00:00'),
    (202, 'Ravi Menon',   'ravi.menon@example.com',   'Kochi',     '2026-12-09 09:01:00'),
    (203, 'Neha Kapoor',  'neha.kapoor@example.com',  'Delhi',     '2026-12-09 09:02:00'),
    (204, 'Imran Shaikh', 'imran.shaikh@example.com', 'Mumbai',    '2026-12-09 09:03:00'),
    (205, 'Divya Nair',   'divya.nair@example.com',   'Chennai',   '2026-12-09 09:04:00'),
    (206, 'Karan Mehta',  'karan.mehta@example.com',  'Ahmedabad', '2026-12-09 09:05:00'),
    (207, 'Sana Iyer',    'sana.iyer@example.com',    'Bengaluru', '2026-12-09 09:06:00'),
    (208, 'Vikram Das',   'vikram.das@example.com',   'Kolkata',   '2026-12-09 09:07:00');

INSERT INTO customer_address (address_id, customer_id, address_type, city, postal_code, updated_at) VALUES
    (1, 201, 'HOME', 'Pune',    '411001', '2026-12-09 09:00:00'),
    (2, 202, 'HOME', 'Kochi',   '682001', '2026-12-09 09:01:00'),
    (3, 203, 'HOME', 'Delhi',   '110001', '2026-12-09 09:02:00'),
    (4, 204, 'HOME', 'Mumbai',  '400001', '2026-12-09 09:03:00'),
    (5, 205, 'HOME', 'Chennai', '600001', '2026-12-09 09:04:00'),
    (6, 201, 'WORK', 'Pune',    '411014', '2026-12-09 09:05:00');

INSERT INTO product (product_id, product_name, brand_id, category_id, list_price, updated_at) VALUES
    (101, 'Trail Runner Shoe', 1, 10, 120.00, '2026-12-09 09:00:00'),
    (102, 'City Sneaker',      2, 10,  99.50, '2026-12-09 09:01:00'),
    (103, 'Rain Jacket',       1, 20, 175.00, '2026-12-09 09:02:00'),
    (104, 'Daypack 20L',       3, 30,  70.00, '2026-12-09 09:03:00'),
    (105, 'Wool Cap',          2, 30,  35.00, '2026-12-09 09:04:00');

INSERT INTO product_variant (variant_id, product_id, sku, color, updated_at) VALUES
    (1, 101, 'TRS-BLK-42', 'Black', '2026-12-09 09:00:00'),
    (2, 101, 'TRS-RED-42', 'Red',   '2026-12-09 09:01:00'),
    (3, 102, 'CSN-WHT-41', 'White', '2026-12-09 09:02:00'),
    (4, 103, 'RJK-BLU-M',  'Blue',  '2026-12-09 09:03:00'),
    (5, 104, 'DPK-GRN-20', 'Green', '2026-12-09 09:04:00'),
    (6, 105, 'WCP-GRY-OS', 'Grey',  '2026-12-09 09:05:00');

INSERT INTO inventory_level (inventory_id, variant_id, warehouse_id, quantity_on_hand, updated_at) VALUES
    (1, 1, 1,  40, '2026-12-09 09:00:00'),
    (2, 2, 1,  25, '2026-12-09 09:01:00'),
    (3, 3, 2,  60, '2026-12-09 09:02:00'),
    (4, 4, 2,  15, '2026-12-09 09:03:00'),
    (5, 5, 1,  80, '2026-12-09 09:04:00'),
    (6, 6, 2, 100, '2026-12-09 09:05:00');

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

INSERT INTO order_item (order_item_id, order_id, variant_id, quantity, unit_price, updated_at) VALUES
    (1,  1001, 1, 1, 120.00, '2026-12-09 09:00:00'),
    (2,  1002, 2, 2, 125.00, '2026-12-09 09:01:00'),
    (3,  1003, 3, 3, 150.00, '2026-12-09 09:02:00'),
    (4,  1004, 4, 1, 175.00, '2026-12-09 09:03:00'),
    (5,  1004, 5, 2,  75.00, '2026-12-09 09:04:00'),
    (6,  1005, 3, 1,  99.50, '2026-12-09 09:05:00'),
    (7,  1006, 4, 1, 175.00, '2026-12-09 09:06:00'),
    (8,  1007, 1, 5, 172.00, '2026-12-09 09:07:00'),
    (9,  1008, 5, 1,  70.00, '2026-12-09 09:08:00'),
    (10, 1009, 2, 4, 160.00, '2026-12-09 09:09:00'),
    (11, 1010, 6, 3,  35.00, '2026-12-09 09:10:00'),
    (12, 1010, 5, 1,  94.99, '2026-12-09 09:11:00');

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

SELECT 'brand' AS source_table, COUNT(*) AS source_rows FROM brand
UNION ALL SELECT 'category', COUNT(*) FROM category
UNION ALL SELECT 'warehouse', COUNT(*) FROM warehouse
UNION ALL SELECT 'customer', COUNT(*) FROM customer
UNION ALL SELECT 'customer_address', COUNT(*) FROM customer_address
UNION ALL SELECT 'product', COUNT(*) FROM product
UNION ALL SELECT 'product_variant', COUNT(*) FROM product_variant
UNION ALL SELECT 'inventory_level', COUNT(*) FROM inventory_level
UNION ALL SELECT 'orders', COUNT(*) FROM orders
UNION ALL SELECT 'order_item', COUNT(*) FROM order_item
UNION ALL SELECT 'payment', COUNT(*) FROM payment
UNION ALL SELECT 'shipment', COUNT(*) FROM shipment;
```

</details>

**Expected:** the last query in the script returns 12 rows. The `source_rows` values are:

| `source_table` | `source_rows` |
|---|---:|
| `brand` | 3 |
| `category` | 3 |
| `warehouse` | 2 |
| `customer` | 8 |
| `customer_address` | 6 |
| `product` | 5 |
| `product_variant` | 6 |
| `inventory_level` | 6 |
| `orders` | 10 |
| `order_item` | 12 |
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
**Why:** every notebook and pipeline today works from this Lakehouse. The control table says what to load. The watermark table says how far each table has got. It starts empty, because the pipeline adds a row the first time a table is switched on.

1. In your workspace, select **+ New item → Lakehouse**. Name it `lh_ecomsphere_s16`. Leave **Lakehouse schemas** selected. Select **Create**.  
   *Schemas let you group tables as `meta`, `dbo`, and `governance`.*

> [!NOTE]
> A real project keeps one Lakehouse for everything. This session starts a new one, so you need nothing from an earlier session.

2. In the Lakehouse ribbon, select **Open notebook → New notebook**. Rename the notebook `nb_s16_setup`.  
   *This notebook creates the control tables. You use it again to switch tables on and to start over.*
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

4. Add a second cell. Paste the code below and run it. It fills the control table with one row per source table. Four tables start switched on.

```python
spark.sql("""
INSERT INTO meta.pipeline_config VALUES
    ('ecomsphere.brand',            'bronze_brand',            'brand_id,brand_name,updated_at,is_deleted',                                              0, 0),
    ('ecomsphere.category',         'bronze_category',         'category_id,category_name,updated_at,is_deleted',                                        0, 0),
    ('ecomsphere.warehouse',        'bronze_warehouse',        'warehouse_id,warehouse_name,city,updated_at,is_deleted',                                 0, 0),
    ('ecomsphere.customer',         'bronze_customer',         'customer_id,full_name,email,city,updated_at,is_deleted',                                 0, 1),
    ('ecomsphere.customer_address', 'bronze_customer_address', 'address_id,customer_id,address_type,city,postal_code,updated_at,is_deleted',            0, 0),
    ('ecomsphere.product',          'bronze_product',          'product_id,product_name,brand_id,category_id,list_price,updated_at,is_deleted',          0, 1),
    ('ecomsphere.product_variant',  'bronze_product_variant',  'variant_id,product_id,sku,color,updated_at,is_deleted',                                  0, 0),
    ('ecomsphere.inventory_level',  'bronze_inventory_level',  'inventory_id,variant_id,warehouse_id,quantity_on_hand,updated_at,is_deleted',            0, 0),
    ('ecomsphere.orders',           'bronze_orders',           'order_id,customer_id,order_status,total_amount,updated_at,is_deleted',                   5, 1),
    ('ecomsphere.order_item',       'bronze_order_item',       'order_item_id,order_id,variant_id,quantity,unit_price,updated_at,is_deleted',            5, 0),
    ('ecomsphere.payment',          'bronze_payment',          'payment_id,order_id,payment_method,amount,payment_status,updated_at,is_deleted',         5, 1),
    ('ecomsphere.shipment',         'bronze_shipment',         'shipment_id,order_id,warehouse_id,shipment_status,updated_at,is_deleted',                5, 0)
""")
```

5. Add a third cell. Paste the code below and run it. It creates the empty watermark table, then lists the control table so you can check it.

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

display(spark.sql("""
SELECT source_table, bronze_table, overlap_minutes, is_active
FROM meta.pipeline_config
ORDER BY source_table
"""))
```

**Expected:** 12 rows, one for each source table. `is_active` is 1 for `ecomsphere.customer`, `ecomsphere.orders`, `ecomsphere.payment`, and `ecomsphere.product`, and 0 for the other eight. `overlap_minutes` is 5 for `ecomsphere.order_item`, `ecomsphere.orders`, `ecomsphere.payment`, and `ecomsphere.shipment`, and 0 for the other eight.

<details>
<summary><b>What each column of <code>meta.pipeline_config</code> does</b></summary>

| Column | What it holds | Used by |
|---|---|---|
| `source_table` | The MySQL table, with its database | The plan notebook, the Lookup that finds the upper bound, and the copy query |
| `bronze_table` | The Bronze table the rows go into | The copy destination |
| `hash_columns` | The columns that go into `record_hash`, as a comma-separated list | The copy query. Every table has different columns, so the list is data. |
| `overlap_minutes` | How many minutes each run reads again | The plan notebook. Tables that record events (`orders`, `order_item`, `payment`, `shipment`) get 5 minutes, because a late commit can happen. Reference tables get 0. |
| `is_active` | 1 loads the table. 0 skips it. | The plan notebook |

Cells 1 to 3 drop and create both tables, so running them again starts over.

</details>

### Step 3 — Create the plan notebook

**Who:** you.  
**Starting state:** `meta.pipeline_config` has 12 rows. `meta.cdc_watermark` is empty.  
**Why:** the pipeline can read a table but can't join two. This notebook joins the control table and the watermark table into one run plan for the pipeline to read.

1. In the `lh_ecomsphere_s16` ribbon, select **Open notebook → New notebook**. Name it `nb_s16_plan`.
2. Paste this into the first cell:

```python
run_id = "manual"
```

3. On that cell's toolbar, select **...** (More commands) → **Toggle parameter cell**. The cell is now marked **Parameters**.  
   *The pipeline replaces `run_id` with its own run ID. That ties the run plan to one run.*
4. Add a second cell. Paste this code. It adds a watermark row for any new active table, then builds the run plan with the start of each table's window.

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

**Expected:** 4 rows: `ecomsphere.customer`, `ecomsphere.orders`, `ecomsphere.payment`, and `ecomsphere.product`. `run_id` is `manual` and `lower_bound` is `1900-01-01 00:00:00` on every row.

> [!NOTE]
> Running the notebook by hand is safe. It only rebuilds the run plan. Keep this run: Step 5 picks the table `meta.run_plan` in a Lookup.

<details>
<summary><b>What the plan notebook does</b></summary>

- The first statement adds a watermark row, dated `1900-01-01`, for every active table that has none. This is how a table that you switch on gets its first watermark.
- The second statement builds `meta.run_plan`. It joins each active control row to its watermark row. `lower_bound` is the watermark minus the table's overlap. With overlap 0, the run reads rows after the watermark. With overlap 5, it starts 5 minutes earlier. It never goes earlier than `1900-01-01 00:00:00`, so a table's first load isn't pushed back before the starting date.
- `CREATE OR REPLACE` rebuilds the table on every run, so it always holds only the current run's plan.

</details>

### Step 4 — Create the finish notebook

**Who:** you.  
**Starting state:** `nb_s16_plan` exists. No pipeline exists yet.  
**Why:** the watermarks must move forward only after every table is copied. This notebook does that last job.

> [!WARNING]
> Never run this notebook by hand. The Bronze tables don't exist yet. The pipeline runs it.

1. In the `lh_ecomsphere_s16` ribbon, select **Open notebook → New notebook**. Name it `nb_s16_finish`.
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

<details>
<summary><b>Where the new watermark comes from</b></summary>

Each Bronze row will carry a column named `cdc_window_end`. It holds the upper bound that the copy used for that table, as text. The notebook takes the newest `cdc_window_end` among this run's rows and stores it as the watermark. A table with no rows in this run keeps its old watermark.

The pipeline can't pass a value out of a ForEach loop, so the rows carry it instead.

</details>

### Step 5 — Create the pipeline and read the run plan

**Who:** you.  
**Starting state:** both notebooks exist, and `meta.run_plan` holds 4 rows.  
**Why:** the pipeline is the one thing that runs the whole load. Its first two activities build the run plan and read it. You build the rest over the next five steps.

```mermaid
flowchart LR
    A["run_plan<br/>Build the run plan"] --> B["lkp_plan<br/>Read the run plan"]
    B --> C["foreach_table<br/>For each table:<br/>lkp_upper_bound, then copy_table"]
    C -->|On success| D["run_finish<br/>Move the watermarks"]
```

1. In your workspace, select **+ New item**, search for **Pipeline**, and create `pl_s16_ingest_mysql`.
2. From **Activities**, add a **Notebook** activity. On **General**, name it `run_plan`.
3. On **Settings**, select the notebook `nb_s16_plan`.

> [!WARNING]
> The parameter name must match the variable in the notebook's parameter cell exactly.

4. Under **Base parameters**, add one parameter of type **String**. It passes the run's ID into the notebook, so the run plan carries it:

   | Name | Value |
   |---|---|
   | `run_id` | `@pipeline().RunId` |

5. Add a **Lookup** activity. On **General**, name it `lkp_plan`.
6. Drag the **On success** handle from `run_plan` onto `lkp_plan`.  
   *The Lookup must wait until the run plan is built.*
7. On **Settings**, select the connection for `lh_ecomsphere_s16`. Choose **Tables** and the table `meta.run_plan`.
8. Clear **First row only**.  
   *With it selected, the Lookup returns one row. You need every row of the run plan.*

> [!TIP]
> If `meta.run_plan` isn't in the table list, select **Refresh**. The table exists after Step 3.

### Step 6 — Loop over the run plan

**Who:** you.  
**Starting state:** the canvas has `run_plan` and `lkp_plan`, connected.  
**Why:** a **ForEach** activity repeats the same activities for each row of the run plan. Inside it, `@item()` is the current row, so `@item().source_table` is the table for this pass.

1. Add a **ForEach** activity. On **General**, name it `foreach_table`.
2. Drag the **On success** handle from `lkp_plan` onto `foreach_table`.
3. On **Settings**, make sure **Sequential** is cleared.  
   *Sequential copies one table at a time. 12 tables would take 12 times as long as one.*
4. Set **Batch count** to `4`.  
   *Four tables at once is faster, and doesn't open 12 connections to a small MySQL server.*
5. In **Items**, select **Add dynamic content** and enter this. It is the run plan that the Lookup read:

```text
@activity('lkp_plan').output.value
```

6. In the ForEach box, select the pencil icon.  
   *The inner canvas opens. Everything you add in the next two steps goes inside the loop.*

### Step 7 — Get the end of the window

**Who:** you.  
**Starting state:** you are inside the `foreach_table` loop. The inner canvas is empty.  
**Why:** before a table is copied, this Lookup fixes where its window ends: the newest `updated_at` right now. The copy and the saved watermark then agree on where the load stopped.

1. Add a **Lookup** activity. On **General**, name it `lkp_upper_bound`.
2. On **Settings**, open the **Connection** list. Select your **Azure Database for MySQL** connection to the `ecomsphere` database.
   1. If you don't have one, select **More**, search for **Azure Database for MySQL**, and select it.
   2. Enter the full server host name from the database owner and the database name `ecomsphere`.
   3. Choose **Basic** authentication. Enter `fabric_reader_s13` and its password.
   4. Don't select a data gateway. Select **Connect**.
3. Under **Use query**, select **Query**. Select **Add dynamic content** and enter this. `@{item().source_table}` makes one query work for every table:

```text
SELECT DATE_FORMAT(MAX(updated_at), '%Y-%m-%d %H:%i:%s') AS new_watermark
FROM @{item().source_table}
```

4. Keep **First row only** selected.  
   *You need one value: the newest `updated_at`.*

**Expected:** the inner canvas shows one activity, `lkp_upper_bound`.

### Step 8 — Copy the table

**Who:** you.  
**Starting state:** you are inside the loop. The canvas has `lkp_upper_bound`.  
**Why:** this is the copy itself. One Copy activity reads each table from MySQL, for its window only.

1. Add a **Copy activity**. On **General**, name it `copy_table`.
2. Drag the **On success** handle from `lkp_upper_bound` onto `copy_table`.  
   *The copy needs the end of the window first.*
3. On **Source**, select the same MySQL connection.
4. Under **Use query**, select **Query**.
5. Select **Add dynamic content** and paste this query. It reads one table's rows for its window, and adds `cdc_op` (the kind of change) and `record_hash`:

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

Three parts come from the run plan, so the same query works for every table:

- `@{item().source_table}` is the table to read.
- `@{item().hash_columns}` is the column list inside `CONCAT_WS`. `CONCAT_WS('|', ...)` joins the column values with `|` between them. `SHA2(..., 256)` turns that text into a 64-character fingerprint. If any value changes, the fingerprint changes.
- `@{item().lower_bound}` is the start of the window: the watermark minus the overlap.

The upper bound comes from `lkp_upper_bound`: the newest `updated_at` in this table when the pass starts. `cdc_op` is `D` for a soft-deleted row and `U` for everything else.

</details>

### Step 9 — Add the run columns and set the destination

**Who:** you.  
**Starting state:** you are inside the loop. `copy_table` has its source query.  
**Why:** the four run columns tag each Bronze row with the run that loaded it. The audit and the finish notebook both read them. The destination sends each table to its own Bronze table.

> [!WARNING]
> Each expression must start with `@`. A space before the `@` turns it into plain text.

1. Under **Advanced → Additional columns**, add the four columns in the table below. For each column:
   1. Select **+ New** and type the name.
   2. Set the **Value** list to **Custom**.
   3. Select the box to its right and choose **Add dynamic content**.
   4. Enter the expression.

   | Name | Expression | What it records |
   |---|---|---|
   | `_ingest_ts` | `@utcNow()` | When Fabric wrote the row |
   | `pipeline_run_id` | `@pipeline().RunId` | Which run loaded the row. The audit uses it to count this run's rows. |
   | `cdc_extracted_at` | `@pipeline().TriggerTime` | When this run started |
   | `cdc_window_end` | `@activity('lkp_upper_bound').output.firstRow.new_watermark` | The end of the window this copy used. The finish notebook uses it to set the watermark. |

2. On **Destination**, select the Lakehouse `lh_ecomsphere_s16` and **Root folder → Tables**.
3. For the table, select **Edit**.
4. In the schema box, enter `dbo`.
5. In the table box, select **Add dynamic content** and enter this. Each pass then writes to the Bronze table named in its run plan row:

```text
@item().bronze_table
```

> [!IMPORTANT]
> Use **Append**, not Overwrite. Bronze keeps every version it receives, including the repeats from the overlap.

6. Set **Table action** to **Append**.
7. Leave **Mapping** empty.  
   *The copy matches columns by name and creates each Bronze table the first time it loads.*
8. At the top of the canvas, select the pipeline name to return to the main canvas.

### Step 10 — Finish the pipeline

**Who:** you.  
**Starting state:** the main canvas shows `run_plan`, `lkp_plan`, and `foreach_table`, connected in that order.  
**Why:** the last activity moves the watermarks. It must run only after every table is copied.

1. Add a **Notebook** activity. On **General**, name it `run_finish`.
2. Drag the **On success** handle from `foreach_table` onto `run_finish`.  
   *On success means that one failed copy stops the run before any watermark moves.*
3. On **Settings**, select the notebook `nb_s16_finish`.
4. Under **Base parameters**, add one parameter of type **String**:

   | Name | Value |
   |---|---|
   | `run_id` | `@pipeline().RunId` |

5. Select **Save**.

**Expected:** the canvas shows four activities in a chain: `run_plan` → `lkp_plan` → `foreach_table` → `run_finish`.

### Step 11 — Run 1: load four tables

**Who:** you.  
**Starting state:** `meta.run_plan` lists 4 active tables. No Bronze table exists. `meta.cdc_watermark` has 4 rows, all `READY` at `1900-01-01`.  
**Why:** a first run with four tables shows that the loop works before you add the other eight.

1. Predict before you run: the four active tables hold 8, 5, 10, and 10 rows. How many rows will Bronze hold in total?
2. Select **Run**.

**Expected:** all four activities succeed.

3. In the SQL analytics endpoint of `lh_ecomsphere_s16`, run this query. It counts the rows in each Bronze table:

```sql
SELECT 'bronze_customer' AS bronze_table, COUNT(*) AS bronze_rows FROM dbo.bronze_customer
UNION ALL SELECT 'bronze_orders',  COUNT(*) FROM dbo.bronze_orders
UNION ALL SELECT 'bronze_payment', COUNT(*) FROM dbo.bronze_payment
UNION ALL SELECT 'bronze_product', COUNT(*) FROM dbo.bronze_product;
```

> [!TIP]
> If a new table doesn't appear, select **Refresh** in the **Explorer** toolbar.

**Expected:** `bronze_customer` 8, `bronze_orders` 10, `bronze_payment` 10, `bronze_product` 5. That is 33 rows: each table loaded once, into its own Bronze table.

4. In the SQL analytics endpoint, read the watermarks:

```sql
SELECT source_object, last_successful_watermark_utc, status
FROM meta.cdc_watermark
ORDER BY source_object;
```

**Expected:** 4 rows, all `SUCCEEDED`. Each watermark is the newest `updated_at` in its table:

| `source_object` | `last_successful_watermark_utc` |
|---|---|
| `ecomsphere.customer` | 2026-12-09 09:07:00 |
| `ecomsphere.orders` | 2026-12-09 09:09:00 |
| `ecomsphere.payment` | 2026-12-09 09:09:00 |
| `ecomsphere.product` | 2026-12-09 09:04:00 |

The loop works. But to see how many rows each table loaded, you would have to open every copy in the monitor. The audit fixes that next.

### Step 12 — Add the audit to the finish notebook

**Who:** you.  
**Starting state:** the pipeline ran once. `nb_s16_finish` has two cells. `governance.pipeline_run_audit` doesn't exist.  
**Why:** Run 1 succeeded, but nothing says how many rows each table loaded. A third cell in the finish notebook writes one audit row per table. The pipeline doesn't change.

1. Open `nb_s16_finish`.

> [!WARNING]
> Don't run this notebook by hand. The pipeline runs it, and it needs the run's own `run_id`.

2. Add a third cell below the second one. Paste this code and don't run it. It creates the audit table if it is missing. Then, for each table in the run, it counts the rows loaded and the new versions, and appends one audit row:

```python
from pyspark.sql import functions as F

spark.sql("CREATE SCHEMA IF NOT EXISTS governance")
spark.sql("""
CREATE TABLE IF NOT EXISTS governance.pipeline_run_audit (
    run_id       STRING,
    source_table STRING,
    bronze_table STRING,
    window_start STRING,
    window_end   STRING,
    rows_loaded  BIGINT,
    new_versions BIGINT,
    status       STRING,
    audited_at   TIMESTAMP
) USING DELTA
""")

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
                       window_end, this_run.count(), new_versions, "SUCCEEDED"))

audit = (spark.createDataFrame(
            audit_rows,
            "run_id string, source_table string, bronze_table string, window_start string, "
            "window_end string, rows_loaded long, new_versions long, status string")
         .withColumn("audited_at", F.current_timestamp()))
audit.write.format("delta").mode("append").saveAsTable("governance.pipeline_run_audit")
```

3. Select **Save**. Leave the first two cells as they are.

<details>
<summary><b>What one audit row means</b></summary>

| Column | Meaning |
|---|---|
| `window_start` | The lower bound the copy used: the watermark minus the overlap |
| `window_end` | The newest upper bound among the rows loaded. It is empty when the run loaded no rows. |
| `rows_loaded` | Rows this run appended to the Bronze table, including repeats from the overlap |
| `new_versions` | Distinct `record_hash` values in this run that Bronze had never received before |
| `status` | `SUCCEEDED` for every table the finish notebook reached. Session 17 adds failed and skipped tables. |

`rows_loaded` minus the repeats is `new_versions`. A table can load 5 rows and have 0 new versions. That means the overlap window only re-read rows that Bronze already had.

The cell finds the new versions by comparing hashes. It takes this run's `record_hash` values and removes any that earlier runs already loaded. What is left is new.

</details>

### Step 13 — Change three rows and switch on the other eight tables

**Why:** Run 2 needs something to find, and eight tables to load. The database owner changes the source first. Then you switch the tables on.

#### 13a — Database owner: change three rows

**Who:** the database owner, once, after everyone has finished Step 12.  
**Starting state:** MySQL holds the 79 rows from Step 1. Orders has 10 rows.

Each change is there to test one thing:

| Change | What Run 2 should show |
|---|---|
| Order `1003` goes from 450.00 to 475.00 | Bronze keeps both versions of the order |
| Order `1011` is new | A new row arrives |
| Customer `203` moves to Gurugram | A change in a table with no overlap |
| `payment` and `product` stay as they are | `payment`: the overlap re-reads rows that are not new. `product`: nothing to load. |

1. Run this in MySQL:

```sql
UPDATE ecomsphere.orders
SET total_amount = 475.00, updated_at = '2026-12-09 10:30:00'
WHERE order_id = 1003;

INSERT INTO ecomsphere.orders (order_id, customer_id, order_status, total_amount, updated_at)
VALUES (1011, 208, 'PLACED', 310.00, '2026-12-09 10:45:00');

UPDATE ecomsphere.customer
SET city = 'Gurugram', updated_at = '2026-12-09 10:35:00'
WHERE customer_id = 203;

SELECT order_id, total_amount, updated_at
FROM ecomsphere.orders
WHERE order_id IN (1003, 1011)
ORDER BY order_id;
```

**Expected in MySQL:** order `1003` is `475.00` at `2026-12-09 10:30:00`. Order `1011` is `310.00` at `2026-12-09 10:45:00`.

#### 13b — You: switch on the other eight tables

**Starting state:** `meta.pipeline_config` has `is_active` = 1 for 4 tables and 0 for 8.

> [!CAUTION]
> Don't run the first three cells of `nb_s16_setup` again. They recreate both control tables, so every watermark is lost.

1. Open `nb_s16_setup`. Add a new cell, paste the code below, and run **only this cell**. It switches on every table in the control table:

```python
spark.sql("UPDATE meta.pipeline_config SET is_active = 1")

display(spark.sql("""
SELECT is_active, COUNT(*) AS tables
FROM meta.pipeline_config
GROUP BY is_active
"""))
```

**Expected:** one row: `is_active` = 1, `tables` = 12.

The pipeline hasn't changed. One `UPDATE` switched on eight tables.

### Step 14 — Run 2: load all 12 tables

**Who:** you.  
**Starting state:** 12 active tables. Four have watermarks from Run 1, and eight have none. MySQL has the three changes from Step 13.  
**Why:** this run shows what metadata-driven means. Eight new tables load with no pipeline change, and the audit shows what each table did.

1. Predict before you run. `payment` didn't change in MySQL, but its overlap is 5 minutes. Will Run 2 load rows for it? Will any of them be new?
2. Select **Run**.

**Expected:** all four activities succeed.

3. In the SQL analytics endpoint, read the audit for this run:

```sql
SELECT source_table, window_start, window_end, rows_loaded, new_versions
FROM governance.pipeline_run_audit
WHERE run_id = (SELECT TOP 1 run_id FROM governance.pipeline_run_audit ORDER BY audited_at DESC)
ORDER BY source_table;
```

**Expected:** 12 rows.

| `source_table` | `window_start` | `window_end` | `rows_loaded` | `new_versions` |
|---|---|---|---:|---:|
| `ecomsphere.brand` | 1900-01-01 00:00:00 | 2026-12-09 09:02:00 | 3 | 3 |
| `ecomsphere.category` | 1900-01-01 00:00:00 | 2026-12-09 09:02:00 | 3 | 3 |
| `ecomsphere.customer` | 2026-12-09 09:07:00 | 2026-12-09 10:35:00 | 1 | 1 |
| `ecomsphere.customer_address` | 1900-01-01 00:00:00 | 2026-12-09 09:05:00 | 6 | 6 |
| `ecomsphere.inventory_level` | 1900-01-01 00:00:00 | 2026-12-09 09:05:00 | 6 | 6 |
| `ecomsphere.order_item` | 1900-01-01 00:00:00 | 2026-12-09 09:11:00 | 12 | 12 |
| `ecomsphere.orders` | 2026-12-09 09:04:00 | 2026-12-09 10:45:00 | 7 | 2 |
| `ecomsphere.payment` | 2026-12-09 09:04:00 | 2026-12-09 09:09:00 | 5 | 0 |
| `ecomsphere.product` | 2026-12-09 09:04:00 | empty | 0 | 0 |
| `ecomsphere.product_variant` | 1900-01-01 00:00:00 | 2026-12-09 09:05:00 | 6 | 6 |
| `ecomsphere.shipment` | 1900-01-01 00:00:00 | 2026-12-09 09:07:00 | 8 | 8 |
| `ecomsphere.warehouse` | 1900-01-01 00:00:00 | 2026-12-09 09:01:00 | 2 | 2 |

4. Add up the run:

```sql
SELECT SUM(rows_loaded) AS rows_loaded, SUM(new_versions) AS new_versions
FROM governance.pipeline_run_audit
WHERE run_id = (SELECT TOP 1 run_id FROM governance.pipeline_run_audit ORDER BY audited_at DESC);
```

**Expected:** `rows_loaded` = 59, `new_versions` = 49.

5. Check that Bronze kept both versions of order `1003`:

```sql
SELECT order_id, total_amount, updated_at, cdc_op
FROM dbo.bronze_orders
WHERE order_id IN (1003, 1011)
ORDER BY order_id, updated_at;
```

**Expected:** 3 rows: order `1003` at `450.00` (09:02:00) and at `475.00` (10:30:00), and order `1011` at `310.00` (10:45:00). `cdc_op` is `U` on all three.

Read the audit like this:

| Table | What the row tells you |
|---|---|
| The eight new tables | `rows_loaded` and `new_versions` both equal the number of rows the table holds in MySQL. Each table loaded in full on its first run. |
| `ecomsphere.customer` and `ecomsphere.orders` | Real changes: 1 changed customer, and 2 new order versions (the changed `1003` and the new `1011`). Orders re-read 5 more rows because its overlap is 5 minutes. |
| `ecomsphere.payment` | 5 rows loaded and 0 new versions. The overlap re-read rows that Bronze already had. This is the cost of the overlap. |
| `ecomsphere.product` | 0 rows and no `window_end`. Nothing changed, so there was nothing to load. |

<details>
<summary><b>What the audit can't tell you yet</b></summary>

Every row says `SUCCEEDED` because the finish notebook runs only when every pass succeeds. If one table fails, the run stops before the audit, and no row is written. Session 17 handles failure: it records failed tables, retries them, and restarts a run.

</details>

### Start again

1. **MySQL (database owner):** run the [seed script in Step 1](#step-1--seed-the-12-source-tables) again. It replaces all 12 tables.
2. **Fabric:** open `nb_s16_setup` and run the **first three cells**, one by one. Don't use **Run all**: it would also run the switch-on cell. Both control tables are recreated.
3. In `nb_s16_setup`, add a new cell, paste this code, and run it. It removes everything the pipeline created:

```python
for row in spark.sql("SELECT bronze_table FROM meta.pipeline_config").collect():
    spark.sql(f"DROP TABLE IF EXISTS dbo.{row.bronze_table}")

spark.sql("DROP TABLE IF EXISTS meta.run_plan")
spark.sql("DROP TABLE IF EXISTS governance.pipeline_run_audit")
```

4. Open `nb_s16_plan` and select **Run all**. This rebuilds `meta.run_plan` with the 4 starting tables, so the pipeline's Lookup has a table to read.

## Check your understanding

1. Run 2 loaded 5 rows for `payment` and none were new. Which setting caused the 5 rows, where does the setting live, and why is it a good trade?
2. `ecomsphere.product` loaded 0 rows in Run 2. How do you know it didn't fail?
3. A new table, `coupon`, must be loaded. It has `updated_at` and `is_deleted`. Which changes do you make, and which do you leave alone?

## FAQ

<details>
<summary><b>How do I add a table?</b></summary>

Give the copy login `SELECT` on it, then add one row to `meta.pipeline_config` with `is_active` = 1. The next run adds its watermark row, copies it from `1900-01-01`, and writes its audit row. The pipeline and the notebooks don't change. This works when the table has an `updated_at` column and an `is_deleted` column, because the copy query uses both.

</details>

<details>
<summary><b>Why does a notebook build the run plan?</b></summary>

A pipeline can read a table but can't join two. The watermark and the control table are separate tables, so the plan notebook joins them and writes the result as `meta.run_plan`. The Lookup then reads a single flat list.

</details>

<details>
<summary><b>Why does each Bronze row carry <code>cdc_window_end</code>?</b></summary>

The upper bound is found inside the ForEach, and a pipeline can't hand a value out of a loop. Writing it onto each row lets the finish notebook read it back. A table with no rows in the run keeps its old watermark.

</details>

<details>
<summary><b>Why is Batch count 4?</b></summary>

Each pass opens its own connection to MySQL. Four at a time finishes sooner than one at a time and doesn't flood a small database. Raise it only if the source can take the load.

</details>

<details>
<summary><b>How many tables can the run plan hold?</b></summary>

A Lookup returns at most 5,000 rows and 4 MB. A list of 12 is far below that.

</details>

<details>
<summary><b>What if two tables need different columns or different rules?</b></summary>

The columns already differ: they are in `hash_columns`. A different rule needs a new column in `meta.pipeline_config`, such as a different load type. Then you change the plan notebook and the copy query once, for every table.

</details>

**Exam note.** DP-700 asks you to design orchestration patterns with notebooks and pipelines, including parameters and dynamic expressions. Today a notebook produced a run plan, a Lookup read it, a ForEach looped over it, and `@item()`, `@pipeline().RunId`, and `@activity()` filled in the table name, the query, and the run columns.

## References

- [Fabric — ForEach activity](https://learn.microsoft.com/en-us/fabric/data-factory/foreach-activity)
- [Fabric — Lookup activity](https://learn.microsoft.com/en-us/fabric/data-factory/lookup-activity)
- [Fabric — Notebook activity](https://learn.microsoft.com/en-us/fabric/data-factory/notebook-activity)
- [Fabric — Azure Database for MySQL in a Copy activity](https://learn.microsoft.com/en-us/fabric/data-factory/connector-azure-database-for-mysql-copy-activity)
- [Fabric — Lakehouse destination and table actions](https://learn.microsoft.com/en-us/fabric/data-factory/connector-lakehouse-copy-activity)
- [Fabric — Expressions and functions](https://learn.microsoft.com/en-us/fabric/data-factory/expression-language)
- [Fabric — Monitor Copy activity](https://learn.microsoft.com/en-us/fabric/data-factory/monitor-copy-activity)
- [Fabric — SQL analytics endpoint metadata sync](https://learn.microsoft.com/en-us/fabric/data-engineering/sql-analytics-endpoint-metadata-sync)
- [Spark SQL — LEFT ANTI JOIN](https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-join.html)
- [MySQL 8.0 — SHA2](https://dev.mysql.com/doc/refman/8.0/en/encryption-functions.html#function_sha2)
- [MySQL 8.0 — CONCAT_WS](https://dev.mysql.com/doc/refman/8.0/en/string-functions.html#function_concat-ws)
