# What we’ll cover

- **Schema** defines the table’s columns and types. The eComSphere target expects an integer `order_amount`.

- **Schema drift** happens when the source changes unexpectedly, such as sending a nested amount or adding `sales_channel`.

- **Schema enforcement** checks writes against the target. You’ll test both batches and verify that rejected writes leave the table intact.

- **Schema evolution** applies a supported, approved schema change. You’ll append the batch with `sales_channel` and inspect what older orders show.

- **Why it matters.** Reports and applications depend on predictable columns and types. When the source changes, decide whether to accept it, transform the input, or reject the batch.

```mermaid
flowchart LR
    A["Seed two orders"] --> B["Reject type change"]
    B --> C["Reject extra column"]
    C --> D["Approve and retry"]
    D --> E["Verify four orders"]
```

| Incoming change | Write setting | Expected result |
| - | - | - |
| Integer amount becomes a nested object | `mergeSchema=false` | Rejected. The target keeps its two rows and two columns. |
| A batch adds `sales_channel` | `mergeSchema=false` | Rejected. The target still has two rows and two columns. |
| Retry the same `sales_channel` batch | `mergeSchema=true` | Two rows are appended. The new column appears and older rows show `NULL`. |

---

# Start here

1. **Workspace.** Open your Fabric Trial workspace. To create one, follow **Workspaces → + New workspace → Advanced → Workspace type → Fabric Trial capacity → Apply**.

2. **Lakehouse.** Open your training Lakehouse or use **+ New item → Lakehouse → `LH_Fabric_Labs` → Create**. Use a lab Lakehouse where you can create and write tables.

3. **Notebook.** In the Lakehouse ribbon, select **Analyze data with → Notebook → New**. Name it `NB_S07_Delta_Schema` and use **PySpark (Python)**. If the Lakehouse is missing from the notebook explorer, use **Add lakehouse** and select it. Check the pin beside the intended Lakehouse. If you change the default after Spark starts, restart Spark before Cell 1.

4. **Run cells individually.** Use one notebook cell per code block. Cells 2 and 4 intentionally fail. Verify the table in Cells 3 and 5.

## Cell 1 Seed the two target orders

This cell creates or resets `s07_orders_lab` in your default training Lakehouse. Look under **Tables → dbo** if Lakehouse schemas are enabled, or directly under **Tables** otherwise. Overwrite mode restores the original rows and `overwriteSchema` restores the two-column schema. Spark may take longer to start on the first run.

```python
table_name = "s07_orders_lab"
base_schema = "order_id INT, order_amount INT"

starting_orders = spark.createDataFrame(
    [(1001, 500), (1002, 750)],
    base_schema
)

(starting_orders.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(table_name))

def target_state():
    target = spark.table(table_name)
    rows = [tuple(row) for row in target.orderBy("order_id").collect()]
    return target.schema, rows

starting_state = target_state()
assert starting_state[0].simpleString() == "struct<order_id:int,order_amount:int>"
assert starting_state[1] == [(1001, 500), (1002, 750)]

spark.table(table_name).printSchema()
spark.table(table_name).orderBy("order_id").show()
```

**Expected result.** Two orders with integer amounts. `target_state()` reads the saved schema and rows for later checks.

| `order_id` (INT) | `order_amount` (INT) |
| -: | -: |
| 1001 | 500 |
| 1002 | 750 |

---

# Task 1 Reject a nested amount in an integer column

**Before the write.** The target stores integers in `order_amount`, such as `500` for order `1001`. Incoming order `1003` sends `{amount: 900, currency: "INR"}` in that field.

## Cell 2 Build and append order 1003 with a nested amount

```python
wrong_type_batch = spark.createDataFrame(
    [(1003, (900, "INR"))],
    "order_id INT, order_amount STRUCT<amount: INT, currency: STRING>"
)

wrong_type_batch.printSchema()
wrong_type_batch.show(truncate=False)

(wrong_type_batch.write
    .format("delta")
    .mode("append")
    .option("mergeSchema", "false")
    .saveAsTable(table_name))
```

**Expected result.** Spark shows `order_amount` as a `struct`, then rejects the append. Look for a field-merge or incompatible-type error involving `order_amount`. The local run returned `DELTA_FAILED_TO_MERGE_FIELDS`. After the expected error, run **Cell 3**. Resolve other errors first.

## Cell 3 Verify the original orders and schema

```python
assert target_state() == starting_state, "The target differs from the starting state."
spark.table(table_name).orderBy("order_id").show()
```

**Expected result.** The assertion passes and these rows are displayed.

| `order_id` (INT) | `order_amount` (INT) |
| -: | -: |
| 1001 | 500 |
| 1002 | 750 |

If the source adopts this format, agree on how to extract the amount and retain the currency before loading it.

---

# Task 2 Reject an unapproved new column

**Before the write.** Both existing types match. The difference is the extra column.

| Target | Incoming batch |
| - | - |
| `order_id INT`, `order_amount INT` | `order_id INT`, `order_amount INT`, **`sales_channel STRING`** |

## Cell 4 Build and append the batch with an extra column

```python
new_column_batch = spark.createDataFrame(
    [(1004, 800, "Web"), (1005, 950, "App")],
    base_schema + ", sales_channel STRING"
)

new_column_batch.printSchema()
new_column_batch.orderBy("order_id").show()

(new_column_batch.write
    .format("delta")
    .mode("append")
    .option("mergeSchema", "false")
    .saveAsTable(table_name))
```

**Expected result.** The preview shows `1004` (Web) and `1005` (App). Delta rejects the append because `sales_channel` is outside the target schema. The local run returned `DELTA_METADATA_MISMATCH`. After the schema mismatch, run **Cell 5**.

## Cell 5 Verify the rejected append left the target intact

```python
assert target_state() == starting_state, "The target differs from the starting state."
spark.table(table_name).printSchema()
spark.table(table_name).orderBy("order_id").show()
```

**Expected result.** The assertion passes. Spark displays these two columns and rows.

| `order_id` (INT) | `order_amount` (INT) |
| -: | -: |
| 1001 | 500 |
| 1002 | 750 |

---

# Task 3 Add the approved column and verify old and new rows

**Purpose.** Retry orders `1004` (Web) and `1005` (App) from Cell 4 with `mergeSchema=true`. Predict what `sales_channel` will show for existing orders `1001` and `1002`. Cell 6 uses `new_column_batch` from Cell 4. Run both cells in the same Spark session.

## Cell 6 Allow schema evolution for this append

```python
assert target_state() == starting_state, "Run Cell 1 to restart the lab."

(new_column_batch.write
    .format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .saveAsTable(table_name))
```

**Expected result.** The append succeeds and adds `sales_channel`. Run **Cell 7** to verify the rows.

## Cell 7 Prove the new schema and all four rows

```python
final_schema, final_rows = target_state()

assert final_schema.simpleString() == (
    "struct<order_id:int,order_amount:int,sales_channel:string>"
)
assert final_schema["sales_channel"].nullable
assert final_rows == [
    (1001, 500, None),
    (1002, 750, None),
    (1004, 800, "Web"),
    (1005, 950, "App"),
]

spark.table(table_name).printSchema()
spark.table(table_name).orderBy("order_id").show()
```

**Expected result.** Four rows and a nullable `sales_channel` column.

| order_id (INT) | order_amount (INT) | sales_channel (STRING) |
| -: | -: | - |
| 1001 | 500 | NULL |
| 1002 | 750 | NULL |
| 1004 | 800 | Web |
| 1005 | 950 | App |

The old orders show `NULL` because their records had no sales-channel value. Populating historical values would require a separate backfill from a trusted source. Order `1003` is absent because its batch was rejected.

`mergeSchema` controls schema evolution for this append. Delta SQL `MERGE` matches rows by a key and can update or insert them. If you want to repeat the exercise or your Spark session has restarted, begin at Cell 1 and run the cells in order.

---

# Active recall

1. What does schema enforcement check when you append to a Delta table?

2. Why did the extra column need a different response from the nested `order_amount`?

3. Why do existing orders show `NULL`, and what would you need to fill those values?

# References

- [Schema evolution for Delta tables](https://learn.microsoft.com/en-us/fabric/data-engineering/delta-lake-schema-evolution)

- [Create a Fabric Trial workspace](https://learn.microsoft.com/en-us/fabric/data-engineering/tutorial-lakehouse-get-started)

- [Create a Lakehouse](https://learn.microsoft.com/en-us/fabric/data-engineering/create-lakehouse)

- [Explore Lakehouse data with a notebook](https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-notebook-explore)
