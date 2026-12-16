# Session 19 — Incremental File Ingestion to Bronze

**60 minutes · Azure Data Lake Storage Gen2 · OneLake shortcut · Lakehouse · Notebook · Delta**

## Today at a glance

**The problem**

- Review files keep arriving in a storage folder. Each run must load the new files and leave the old ones alone.
- Reading the whole folder every run adds every row again. A file that the owner fixes and uploads under the same name is easy to miss.

**What you build**

- A notebook that loads only the files that are new or changed.
- A **file log**, a table with one row for each file loaded, so the notebook knows what it has already read.
- A check that matches the lines in each file to the rows in Bronze.

**Three approaches, one after the other**

| Approach | What it does | What you see | What it still can't do |
|---|---|---|---|
| **1. Append every file.** Step 2. | Reads the whole folder on every run and adds the rows. | 11 rows. Run again with nothing new: 22 rows. | Tell an old file from a new one. |
| **2. Log the file names.** Steps 3–4. | Loads only files whose name is not in the log. | 11 rows. A rerun adds 0. A new file: 13 rows. Then the owner fixes a file: still the old rows. | See a file that changed under the same name. |
| **3. Log the name, size, and modified time, and replace each file's rows.** Steps 5–7. | Loads a file when any of the three has changed, and writes its rows in place of the old ones. | The fixed file: 13 rows, 0 bad lines. A run stopped halfway, then rerun: 16 rows, not 19. Every file matches: 6/6, 5/5, 2/2, 3/3. | Start itself. A person starts each run. |

| Time | What you do | Section |
|---|---|---|
| 0–4 min | Read the plan | This page |
| 4–12 min | Create the Lakehouse and the shortcut | [Step 1](#step-1--create-the-lakehouse-and-the-shortcut) |
| 12–21 min | Approach 1: append every file | [Step 2](#step-2--append-every-file) |
| 21–30 min | Approach 2: log the file names | [Step 3](#step-3--log-the-file-names) |
| 30–34 min | Approach 2: a file is fixed | [Step 4](#step-4--a-file-is-fixed) |
| 34–45 min | Approach 3: log size and time, replace rows | [Step 5](#step-5--log-size-and-time-and-replace-the-rows) |
| 45–53 min | Approach 3: stop a run and run it again | [Step 6](#step-6--stop-a-run-and-run-it-again) |
| 53–60 min | Match lines to rows | [Step 7](#step-7--match-lines-to-rows) |

## What you will build

| Object | What it is | Why it exists |
|---|---|---|
| `ecomsphere-s19` | A container in an ADLS Gen2 storage account | Holds the review files in `customer_review_feed/landing/` |
| `lh_ecomsphere_s19` | A Lakehouse | One place for the shortcut, the notebook, and the tables |
| `customer_review_feed` | A shortcut under **Files** | Lets the Lakehouse read the storage folder without copying it |
| `nb_s19_incremental_reviews` | A notebook | Reads the files and writes the two tables below |
| `dbo.bronze_customer_review_feed` | A Delta table | The Bronze table: one row for each line of each file |
| `meta.file_load_log` | A Delta table | The file log |

| Term | What it means |
|---|---|
| **Incremental load** | A load that reads only what is new or changed since the last run. |
| **Shortcut** | A pointer in your Lakehouse to data that stays where it is. |
| **Bad line** | A line in a file that is not valid JSON. Bronze keeps it as a row. |
| **File log** | The table `meta.file_load_log`: one row for each file loaded. |

<details>
<summary><b>If you took Session 18: what changed</b></summary>

- Everything is new: a new container, a new Lakehouse, and a new shortcut. There is no pipeline.
- The review files and the column types are the same as before. You paste the types instead of building them.

</details>

## What you need

| Item | Value in this lesson | Where you get it |
|---|---|---|
| Fabric workspace | A workspace on an active Trial or paid capacity | Your own workspace, or the class workspace |
| Storage URL | `https://<account-name>.dfs.core.windows.net` | The storage owner |
| SAS token | A time-limited key to the container `ecomsphere-s19`, with **Read**, **List**, and **Execute**, valid for the day | The storage owner |

The storage owner sets up the storage before the session. During the session the owner adds or replaces a file three times. You only read the files. You can't change or delete them.

---

## Exercise

<details>
<summary><b>Before the session — storage owner: create the storage, the first two files, and the SAS token</b></summary>

**Who:** the storage owner, once for the whole class. Learners skip this block: get the storage URL and the SAS token from the owner, then go to [Step 1](#step-1--create-the-lakehouse-and-the-shortcut).  
**Starting state:** an Azure subscription where you can create a storage account, and a resource group or permission to create one.

**A — Create the storage account**

> [!IMPORTANT]
> **Enable hierarchical namespace** can only be chosen when the account is created. Without it, the account can't be used for an ADLS Gen2 shortcut.

1. In the Azure portal, search for **Storage accounts**, select it, and select **Create**.
2. Set the fields below, tab by tab. Select **Next** to move to the next tab.

   | Tab | Field | Value | Why |
   |---|---|---|---|
   | **Basics** | **Subscription** | Your subscription | |
   | **Basics** | **Resource group** | An existing one, or **Create new** | |
   | **Basics** | **Storage account name** | 3 to 24 lowercase letters and numbers, such as `ecomspheres19` plus a few digits | Must be unique across Azure. It becomes part of the URL. |
   | **Basics** | **Region** | Your Fabric capacity's region, or the nearest | Reads across regions are slower and can cost more |
   | **Basics** | **Preferred storage type** | **Azure Blob Storage or Azure Data Lake Storage Gen 2** | |
   | **Basics** | **Performance** | **Standard** | |
   | **Basics** | **Redundancy** | **Locally-redundant storage (LRS)** | Practice data needs no more |
   | **Advanced** | **Enable hierarchical namespace** | Ticked | Gives the account real folders |
   | **Networking** | **Public network access** | Allows access from all networks | A firewall blocks Fabric unless trusted access is set up |
   | **Security** | **Enable storage account key access** | Selected | The SAS token in part C is signed with the account key |

   Leave every other setting, and the **Data protection**, **Encryption**, and **Tags** tabs, as they are.
3. On **Review + create**, wait for the validation to pass. Select **Create**. When the deployment finishes, select **Go to resource**.

**Expected:** the **Overview** page shows **Hierarchical namespace** as **Enabled** under **Properties**. The storage URL is `https://<account-name>.dfs.core.windows.net`.

**B — Create the container and upload the first two files**

1. Under **Data storage**, select **Containers**, then **+ Container**. In **Name**, enter `ecomsphere-s19`. Leave every other setting as it is. Select **Create**.
2. Open the container. Select **Add directory** and name it `customer_review_feed`. Open it. Select **Add directory** again, name it `landing`, and open it.
3. Save the two files below on your computer, with exactly these names. They are JSON Lines files: one JSON object on each line. Keep the original `reviews_002.json`: you need it again to start over.

<details>
<summary><b>reviews_001.json: 6 lines</b></summary>

```text
{"review_id": 5001, "order_id": 1001, "customer_id": 201, "product_id": 101, "rating": 5, "review_text": "Great fit and very light.", "review_ts": "2026-12-10T08:15:00"}
{"review_id": 5002, "order_id": 1002, "customer_id": 202, "product_id": 102, "rating": 4, "review_text": "Comfortable for daily walks.", "review_ts": "2026-12-10T08:40:00"}
{"review_id": 5003, "order_id": 1003, "customer_id": 203, "product_id": 103, "rating": 5, "review_text": "Kept me dry in heavy rain.", "review_ts": "2026-12-10T09:05:00"}
{"review_id": 5004, "order_id": 1004, "customer_id": 201, "product_id": 104, "rating": 3, "review_text": "Good size, zip feels weak.", "review_ts": "2026-12-10T09:30:00"}
{"review_id": 5005, "order_id": 1005, "customer_id": 204, "product_id": 102, "rating": 4, "review_text": "Looks better than the photos.", "review_ts": "2026-12-10T10:10:00"}
{"review_id": 5006, "order_id": 1006, "customer_id": 205, "product_id": 103, "rating": 2, "review_text": "Too warm for the price.", "review_ts": "2026-12-10T10:45:00"}
```

</details>

<details>
<summary><b>reviews_002.json: 5 lines, and the third line is cut off on purpose</b></summary>

```text
{"review_id": 5007, "order_id": 1007, "customer_id": 206, "product_id": 103, "rating": 5, "review_text": "Perfect for the monsoon.", "review_ts": "2026-12-10T11:20:00"}
{"review_id": 5008, "order_id": 1008, "customer_id": 202, "product_id": 104, "rating": 4, "review_text": "Holds a full day of gear.", "review_ts": "2026-12-10T11:55:00"}
{"review_id": 5009, "order_id": 1009, "customer_id": 207, "product_id": 105, "rating": 4, "review_text": "Arrived late but fine."
{"review_id": 5010, "order_id": 1010, "customer_id": 208, "product_id": 102, "rating": 5, "review_text": "My daily pair now.", "review_ts": "2026-12-10T13:05:00"}
{"review_id": 5011, "order_id": 1004, "customer_id": 201, "product_id": 105, "rating": 4, "review_text": "Soft and warm.", "review_ts": "2026-12-10T13:40:00"}
```

</details>

4. In the folder `landing`, select **Upload**. Select both files. Select **Upload**.

**Expected:** the folder holds two files. On your computer, `reviews_001.json` has 6 lines and `reviews_002.json` has 5.

**C — Create the SAS token**

> [!CAUTION]
> A SAS token works like a password for the container. Set a short expiry, and don't paste it into a chat, a screenshot, or a recording.

1. Go up to the container `ecomsphere-s19`. In the left menu, under **Settings**, select **Shared access tokens**.
2. Set the fields below.

   | Field | Value | Why |
   |---|---|---|
   | **Signing method** | **Account key** | Learners never see the key |
   | **Signing key** | **Key 1** | |
   | **Stored access policy** | **None** | The token carries its own permissions and expiry |
   | **Permissions** | Tick **Read**, **List**, and **Execute**. Nothing else. | Read and List let Fabric browse and read. An ADLS Gen2 shortcut also needs Execute. Learners can't change or delete files. |
   | **Start** | Leave as it is | |
   | **Expiry** | A few hours after the session ends | A short expiry limits the harm if the token leaks |
   | Time zone lists | Your own time zone | |
   | **Allowed IP addresses** | Empty | Fabric's addresses aren't fixed, so a list could block it |
   | **Allowed protocols** | **HTTPS only** | |

3. Select **Generate SAS token and URL**.
4. Copy the **Blob SAS token**. Share it with the learners, together with the storage URL.

**Expected:** a **Blob SAS token** and a **Blob SAS URL** appear below the button.

</details>

### Step 1 — Create the Lakehouse and the shortcut

**Why:** the shortcut lets Fabric read the files where they are. The notebook reads the files through it and writes its tables into the Lakehouse.

#### 1a — Create the Lakehouse

**Who:** you.  
**Starting state:** an empty workspace for today. You have the storage URL and the SAS token from the storage owner.

1. In your workspace, select **+ New item**, then search for and select **Lakehouse**.
2. Set the fields below.

   | Field | Value | Why |
   |---|---|---|
   | Name | `lh_ecomsphere_s19` | |
   | **Lakehouse schemas** | Leave selected | Schemas let you name tables `dbo.<table>` and `meta.<table>` |
   | **Sensitivity label** | Leave as it is, if the list appears | |

3. Select **Create**.

**Expected:** the Lakehouse opens with empty **Tables** and **Files** folders.

#### 1b — Create the shortcut

**Starting state:** `lh_ecomsphere_s19` is open and empty. The storage folder `customer_review_feed/landing` holds `reviews_001.json` (6 lines) and `reviews_002.json` (5 lines).

> [!IMPORTANT]
> Use the `dfs` address, not the `blob` address. A shortcut to ADLS Gen2 needs the `dfs` endpoint.

1. In the **Explorer** pane, right-click the **Files** folder and select **New shortcut**.
2. Under **External sources**, select **Azure Data Lake Storage Gen2**.
3. Set the fields below, then select **Next**.

   | Field | Value | Why |
   |---|---|---|
   | **URL** | The storage URL, starting `https://` and ending `.dfs.core.windows.net` | |
   | **Connection** | **Create new connection** | The connection fields appear below it |
   | **Connection name** | `adls_ecomsphere_s19` | |
   | **Authentication kind** | **Shared Access Signature (SAS)** | |
   | SAS token | The token from the storage owner | |

4. Expand the container `ecomsphere-s19`. Select the checkbox next to the folder `customer_review_feed`. Select **Next**.  
   *Point at a folder, not at the container itself.*
5. Check that the shortcut name is `customer_review_feed`. Select **Create**.
6. In **Files**, expand `customer_review_feed`, then `landing`.

**Expected:** `landing` shows `reviews_001.json` and `reviews_002.json`. Nothing was copied.

> [!TIP]
> If the folder list is empty, check that the SAS token has **List** and **Execute**, and that it has not expired.

### Step 2 — Append every file

**Who:** you.  
**Starting state:** the shortcut shows two files in `Files/customer_review_feed/landing/`, with 6 and 5 lines. There are no tables yet.  
**Why:** appending everything is the first thing most people write. Run it twice and see what the second run does.

1. In `lh_ecomsphere_s19`, open the ribbon, then select **Open notebook → New notebook**. Rename it `nb_s19_incremental_reviews`.  
   *The Lakehouse is attached, so the path `Files/...` points into it.*
2. Paste the code below into the first cell and run it. It sets the time zone and the folder path, and it writes down the column types, which is the **schema**. The last column, `_corrupt_record`, receives the raw text of a bad line.

```python
# Setup: imports, time zone, folder path, and the table's column types
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, TimestampType

spark.conf.set("spark.sql.session.timeZone", "UTC")

landing = "Files/customer_review_feed/landing"

review_schema = StructType([
    StructField("review_id",       IntegerType()),
    StructField("order_id",        IntegerType()),
    StructField("customer_id",     IntegerType()),
    StructField("product_id",      IntegerType()),
    StructField("rating",          IntegerType()),
    StructField("review_text",     StringType()),
    StructField("review_ts",       TimestampType()),
    StructField("_corrupt_record", StringType()),
])
```

3. Add a second cell. Paste the code below and run it. It defines `read_reviews`, which reads the files you give it, keeps a bad line instead of stopping, and adds two **lineage columns**: `_source_file` (the file a row came from) and `_ingest_ts` (the load time).

```python
# Setup: read some review files and add the two lineage columns
def read_reviews(paths):
    return (
        spark.read.schema(review_schema)
        .option("mode", "PERMISSIVE")
        .json(paths)
        .select("*", F.col("_metadata.file_path").alias("_source_file"))
        .withColumn("_ingest_ts", F.current_timestamp())
    )
```

4. Add a third cell. Paste the code below and run it. It reads every file in the folder and appends the rows to Bronze. The first run creates the table.

```python
(read_reviews(landing + "/*.json")
    .write.format("delta")
    .mode("append")
    .saveAsTable("dbo.bronze_customer_review_feed"))
```

5. Add a fourth cell. Paste the code below and run it. It defines `show_state` and runs it. The query counts the rows, the different reviews, and the bad lines.

```python
# Setup: show the rows, the different reviews, and the bad lines in Bronze
def show_state():
    display(spark.sql("""
    SELECT COUNT(*)                  AS rows_in_bronze,
           COUNT(DISTINCT review_id) AS distinct_reviews,
           COUNT(_corrupt_record)    AS bad_lines
    FROM dbo.bronze_customer_review_feed
    """))

show_state()
```

**Expected:** `rows_in_bronze` 11, `distinct_reviews` 10, `bad_lines` 1. The files hold 11 lines: 10 good ones and the bad line.

6. Run the third cell again.  
   *Nothing in the folder has changed since the last run.*
7. Run the fourth cell again.

**Expected:** `rows_in_bronze` 22, `distinct_reviews` 10, `bad_lines` 2. Every review is in Bronze twice, and nothing in the table says which copy is the old one.

> [!TIP]
> If the notebook session restarts, run the cells whose first line starts with `# Setup` again, from the top. Don't run the third cell again unless you want more rows.

### Step 3 — Log the file names

**Why:** to load only new files, the notebook has to remember which files it has loaded. A file log is that memory. This step uses the file name.

#### 3a — You: build the log and load the two files

**Who:** you.  
**Starting state:** `dbo.bronze_customer_review_feed` holds 22 rows, 2 of them bad lines. The folder holds two files. The file log doesn't exist.

> [!WARNING]
> From here on, run one cell at a time with its own **Run** button. Don't use **Run all**: the cell in item 1 empties both tables.

1. Select the third cell and replace its code with the code below. Run it. It drops the Bronze table, then creates the file log with five columns. The log holds the file's path, size, and modified time, the number of rows loaded, and when.

```python
spark.sql("DROP TABLE IF EXISTS dbo.bronze_customer_review_feed")
spark.sql("CREATE SCHEMA IF NOT EXISTS meta")
spark.sql("DROP TABLE IF EXISTS meta.file_load_log")
spark.sql("""
CREATE TABLE meta.file_load_log (
    file_path     STRING,
    file_size     BIGINT,
    file_modified TIMESTAMP,
    rows_loaded   BIGINT,
    loaded_ts     TIMESTAMP
) USING DELTA
""")
```

2. Add a fifth cell. Paste the code below and run it. It defines three helpers. `list_files` lists the files in the folder with their size and modified time, without reading their contents. `show_files` and `show_log` display the folder and the file log.

```python
# Setup: list the folder, and show the folder and the file log
def list_files():
    return (
        spark.read.format("binaryFile").option("pathGlobFilter", "*.json").load(landing)
        .select(
            F.col("_metadata.file_path").alias("file_path"),
            F.col("_metadata.file_size").alias("file_size"),
            F.col("_metadata.file_modification_time").alias("file_modified"),
        )
    )

def show_files():
    display(list_files().select(
        F.regexp_extract("file_path", "[^/]+$", 0).alias("file_name"), "file_size", "file_modified"
    ).orderBy("file_name"))

def show_log():
    display(spark.table("meta.file_load_log").select(
        F.regexp_extract("file_path", "[^/]+$", 0).alias("file_name"), "file_size", "file_modified", "rows_loaded", "loaded_ts"
    ).orderBy("loaded_ts"))
```

3. Add a sixth cell. Paste the code below and run it. It finds the files whose name is not in the file log. For each one it appends the rows to Bronze, counts them, and writes a log row.

```python
files = list_files()
logged = spark.table("meta.file_load_log").select("file_path")
todo = files.join(logged, "file_path", "left_anti").collect()
print("files to load:", len(todo))

for f in todo:
    read_reviews([f.file_path]).write.format("delta").mode("append").saveAsTable("dbo.bronze_customer_review_feed")
    rows = spark.table("dbo.bronze_customer_review_feed").filter(F.col("_source_file") == f.file_path).count()
    log_row = spark.createDataFrame(
        [(f.file_path, f.file_size, f.file_modified, rows)],
        "file_path string, file_size long, file_modified timestamp, rows_loaded long",
    )
    log_row.withColumn("loaded_ts", F.current_timestamp()).write.format("delta").mode("append").saveAsTable("meta.file_load_log")
```

**Expected:** `files to load: 2`.

4. Run the fourth cell.

**Expected:** `rows_in_bronze` 11, `distinct_reviews` 10, `bad_lines` 1.

5. Add a seventh cell. Paste the code below and run it. It shows the folder, then the file log.

```python
show_files()
show_log()
```

**Expected:** the folder shows 2 files. The file log shows 2 rows: `reviews_001.json` with `rows_loaded` 6, and `reviews_002.json` with 5.

6. Run the sixth cell again.  
   *Nothing in the folder has changed. This is the run that doubled the rows in Step 2.*

**Expected:** `files to load: 0`.

7. Run the fourth cell.

**Expected:** `rows_in_bronze` 11. The rerun added nothing.

#### 3b — Storage owner: add a file

**Who:** the storage owner.  
**Starting state:** the folder `customer_review_feed/landing` holds two files.

1. Save the file below on your computer as `reviews_003.json`, with 2 lines.

<details>
<summary><b>reviews_003.json: 2 lines</b></summary>

```text
{"review_id": 5012, "order_id": 1003, "customer_id": 203, "product_id": 105, "rating": 5, "review_text": "Second order, same quality.", "review_ts": "2026-12-11T08:05:00"}
{"review_id": 5013, "order_id": 1005, "customer_id": 204, "product_id": 101, "rating": 3, "review_text": "Runs half a size small.", "review_ts": "2026-12-11T08:50:00"}
```

</details>

2. In the Azure portal, open the container `ecomsphere-s19` and the folder `customer_review_feed/landing`. Select **Upload**, select `reviews_003.json`, and select **Upload**.

**Expected:** the folder holds three files.

#### 3c — You: load the new file

**Who:** you.  
**Starting state:** Bronze holds 11 rows. The file log has 2 rows. The folder holds three files.

1. Run the sixth cell.  
   *The shortcut shows the new file at once. You didn't copy anything.*

**Expected:** `files to load: 1`.

2. Run the fourth cell.

**Expected:** `rows_in_bronze` 13, `distinct_reviews` 12, `bad_lines` 1.

3. Run the seventh cell.

**Expected:** the folder shows 3 files. The file log shows 3 rows. `reviews_003.json` has `rows_loaded` 2.

<details>
<summary><b>How the sixth cell finds the new files</b></summary>

`left_anti` is a join that keeps only the rows on the left that have no match on the right. Here, a file in the folder stays on the list only if its path is not in the file log.

The log row is written after the rows are loaded. If a run stops between the two, the file has no log row, so the next run loads it again. Step 6 looks at that case.

</details>

### Step 4 — A file is fixed

**Why:** files change as well as arrive. You see what a log of names does when a file is fixed and uploaded again under the same name.

#### 4a — Storage owner: upload the fixed file

**Who:** the storage owner.  
**Starting state:** the folder `customer_review_feed/landing` holds `reviews_001.json`, `reviews_002.json`, and `reviews_003.json`. In `reviews_002.json` the third line is cut off.

1. Save the file below on your computer as `reviews_002.json`, with 5 lines. Line 3 is now complete. Don't overwrite the original you kept.

<details>
<summary><b>reviews_002.json, fixed: 5 lines</b></summary>

```text
{"review_id": 5007, "order_id": 1007, "customer_id": 206, "product_id": 103, "rating": 5, "review_text": "Perfect for the monsoon.", "review_ts": "2026-12-10T11:20:00"}
{"review_id": 5008, "order_id": 1008, "customer_id": 202, "product_id": 104, "rating": 4, "review_text": "Holds a full day of gear.", "review_ts": "2026-12-10T11:55:00"}
{"review_id": 5009, "order_id": 1009, "customer_id": 207, "product_id": 105, "rating": 4, "review_text": "Arrived late but fine.", "review_ts": "2026-12-10T12:30:00"}
{"review_id": 5010, "order_id": 1010, "customer_id": 208, "product_id": 102, "rating": 5, "review_text": "My daily pair now.", "review_ts": "2026-12-10T13:05:00"}
{"review_id": 5011, "order_id": 1004, "customer_id": 201, "product_id": 105, "rating": 4, "review_text": "Soft and warm.", "review_ts": "2026-12-10T13:40:00"}
```

</details>

2. In the folder `landing`, select **Upload**. Select the fixed `reviews_002.json`.
3. Tick **Overwrite if files already exist**. Select **Upload**.  
   *The new file replaces the old one under the same name.*

**Expected:** the folder still holds three files. `reviews_002.json` shows a new size and a new modified time.

#### 4b — You: load again

**Who:** you.  
**Starting state:** Bronze holds 13 rows, 1 of them a bad line. The file log has 3 rows, and its row for `reviews_002.json` describes the old file.

1. Run the sixth cell.

**Expected:** `files to load: 0`. The name `reviews_002.json` is in the file log, so the cell skips it.

2. Run the fourth cell.

**Expected:** `rows_in_bronze` 13, `distinct_reviews` 12, `bad_lines` 1. The bad line is still in Bronze, though the file no longer has one.

3. Run the seventh cell.

**Expected:** `reviews_002.json` has a different `file_size` and a later `file_modified` in the folder than in the file log.

The log already holds the old size and time. The sixth cell compares names only, so it never uses them.

### Step 5 — Log size and time, and replace the rows

**Who:** you.  
**Starting state:** Bronze holds 13 rows with 1 bad line. The file log has 3 rows. The folder holds the fixed `reviews_002.json`.  
**Why:** a file has changed when its name, size, or modified time has changed. The notebook now compares all three, which together are the file's **fingerprint**. When a file has changed, the notebook writes its new rows in place of its old rows.

1. Select the sixth cell and replace its code with the code below. Run it. It loads every file whose fingerprint is not in the file log. It writes each file with `replaceWhere`, which replaces only the rows that match a condition, here the rows of that file.

```python
stop_before_log = False

files = list_files()
logged = spark.table("meta.file_load_log").select("file_path", "file_size", "file_modified")
todo = files.join(logged, ["file_path", "file_size", "file_modified"], "left_anti").collect()
print("files to load:", len(todo))

for f in todo:
    (read_reviews([f.file_path]).write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"_source_file = '{f.file_path}'")
        .saveAsTable("dbo.bronze_customer_review_feed"))
    if stop_before_log:
        raise Exception("Stopped after the rows were written and before the log row.")
    rows = spark.table("dbo.bronze_customer_review_feed").filter(F.col("_source_file") == f.file_path).count()
    log_row = spark.createDataFrame(
        [(f.file_path, f.file_size, f.file_modified, rows)],
        "file_path string, file_size long, file_modified timestamp, rows_loaded long",
    )
    log_row.withColumn("loaded_ts", F.current_timestamp()).write.format("delta").mode("append").saveAsTable("meta.file_load_log")
```

**Expected:** `files to load: 1`. Only the fixed file has a fingerprint that is not in the log.

2. Run the fourth cell.

**Expected:** `rows_in_bronze` 13, `distinct_reviews` 13, `bad_lines` 0. The 5 old rows of `reviews_002.json` were replaced by 5 new rows. Review 5009 is now a good row.

3. Run the seventh cell.

**Expected:** the file log shows 4 rows. `reviews_002.json` appears twice, with two sizes. Its newer row has `rows_loaded` 5.

4. Run the sixth cell again.

**Expected:** `files to load: 0`. Every fingerprint in the folder is in the log.

<details>
<summary><b>What changed in the sixth cell, and why the order matters</b></summary>

Three things changed:

- The join compares the path, the size, and the modified time, not the path alone.
- The write is `overwrite` with `replaceWhere`. It removes the rows of this file and writes the new ones in one step. Other files' rows are not touched.
- The log row is still written last.

If the cell wrote the log row first and the load then failed, the log would say a file was loaded when it was not, and no run would ever load it. Written last, a stopped run leaves a file that looks new, so the next run loads it again. With `replaceWhere` that second load replaces the first and doesn't add to it.

</details>

### Step 6 — Stop a run and run it again

**Why:** a run can stop between writing the rows and writing the log row, for example when the session ends. You stop one on purpose and then run it again.

#### 6a — Storage owner: add a file

**Who:** the storage owner.  
**Starting state:** the folder `customer_review_feed/landing` holds three files.

1. Save the file below on your computer as `reviews_004.json`, with 3 lines.

<details>
<summary><b>reviews_004.json: 3 lines</b></summary>

```text
{"review_id": 5014, "order_id": 1006, "customer_id": 205, "product_id": 101, "rating": 4, "review_text": "Second pair, still happy.", "review_ts": "2026-12-12T09:10:00"}
{"review_id": 5015, "order_id": 1007, "customer_id": 206, "product_id": 104, "rating": 5, "review_text": "Strong straps, easy to adjust.", "review_ts": "2026-12-12T09:45:00"}
{"review_id": 5016, "order_id": 1008, "customer_id": 202, "product_id": 105, "rating": 3, "review_text": "Colour is a little darker.", "review_ts": "2026-12-12T10:20:00"}
```

</details>

2. In the folder `landing`, select **Upload**, select `reviews_004.json`, and select **Upload**.

**Expected:** the folder holds four files.

#### 6b — You: stop the run, then run it again

**Who:** you.  
**Starting state:** Bronze holds 13 rows, none of them bad lines. The file log has 4 rows. The folder holds four files.

1. In the sixth cell, change the first line to `stop_before_log = True`. Run the cell.  
   *The switch makes the cell raise an error after it writes the rows.*

**Expected:** the cell prints `files to load: 1`, then fails with `Stopped after the rows were written and before the log row.`

2. Run the fourth cell.

**Expected:** `rows_in_bronze` 16, `distinct_reviews` 16, `bad_lines` 0. The rows of `reviews_004.json` are in Bronze.

3. Run the seventh cell.

**Expected:** the file log still has 4 rows, and none is for `reviews_004.json`. The rows are in Bronze and the log doesn't know.

4. In the sixth cell, change the first line back to `stop_before_log = False`. Run the cell.

**Expected:** `files to load: 1`. The log has no row for `reviews_004.json`, so the cell loads it again.

5. Run the fourth cell.

**Expected:** `rows_in_bronze` 16. Not 19: the second load replaced the 3 rows of the first.

6. Run the seventh cell.

**Expected:** the file log shows 5 rows. `reviews_004.json` has `rows_loaded` 3.

### Step 7 — Match lines to rows

**Who:** you.  
**Starting state:** Bronze holds 16 rows. The file log has 5 rows. The folder holds four files, with 6, 5, 2, and 3 lines.  
**Why:** a load that ran without an error can still be wrong. To **reconcile** is to match what the source holds to what the target holds. Two checks tell you whether any file was missed, lost, or loaded twice.

1. Add an eighth cell. Paste the code below and run it. It counts the lines in each file by reading the files as plain text. It counts the rows in each file in Bronze. It puts the two counts side by side.

```python
spark.read.text(landing + "/*.json").select("_metadata.file_path").createOrReplaceTempView("file_lines")

display(spark.sql("""
SELECT regexp_extract(COALESCE(l.file_path, b._source_file), '[^/]+$', 0) AS file_name,
       l.n AS lines_in_file, b.n AS rows_in_bronze, l.n = b.n AS match
FROM (SELECT file_path, COUNT(*) AS n FROM file_lines GROUP BY 1) l
FULL OUTER JOIN (SELECT _source_file, COUNT(*) AS n FROM dbo.bronze_customer_review_feed GROUP BY 1) b
  ON l.file_path = b._source_file
ORDER BY 1
"""))
```

**Expected:** 4 rows. Every file matches.

| file_name | lines_in_file | rows_in_bronze | match |
|---|---|---|---|
| `reviews_001.json` | 6 | 6 | true |
| `reviews_002.json` | 5 | 5 | true |
| `reviews_003.json` | 2 | 2 | true |
| `reviews_004.json` | 3 | 3 | true |

2. Add a ninth cell. Paste the code below and run it. It counts the files in the folder whose fingerprint is not in the file log.

```python
not_loaded = list_files().join(
    spark.table("meta.file_load_log"), ["file_path", "file_size", "file_modified"], "left_anti"
)
print("files not yet loaded:", not_loaded.count())
```

**Expected:** `files not yet loaded: 0`.

<details>
<summary><b>What a mismatch would tell you</b></summary>

| What you see | What it means |
|---|---|
| `lines_in_file` is larger than `rows_in_bronze` | Lines were dropped, or the file changed after it was loaded. |
| `rows_in_bronze` is larger than `lines_in_file` | Rows were added twice, as in Step 2. |
| A file has `lines_in_file` but a null `rows_in_bronze` | The file was never loaded. |
| `files not yet loaded` is more than 0 | The folder has a new or changed file. Run the sixth cell. |

The first check reads the files as text, so it doesn't depend on whether the JSON parsed. The second compares the folder with the file log.

</details>

### Start again

1. **Storage owner:** in the container, delete `reviews_003.json` and `reviews_004.json` from the folder `landing`. Upload the original `reviews_002.json` again, with **Overwrite if files already exist** ticked.
2. **Fabric:** open `nb_s19_incremental_reviews` and run the third cell. It is now the reset cell: it empties Bronze and the file log.
3. To go through Steps 3 to 7 again, paste the Step 3 code into the sixth cell. Then follow Step 3 from item 2 on.
4. To repeat Step 2, paste the Step 2 code into the third cell. Run it twice, and run the fourth cell after each run.

## Check your understanding

1. The owner re-uploads a file with the same name and different content. Which parts of the fingerprint tell you? What does the name alone tell you?
2. A run wrote the rows of a file and stopped before the log row. Why does the next run not add the rows twice?
3. The file log shows `reviews_002.json` twice. Which row describes the file that is in the folder now?

## FAQ

<details>
<summary><b>Why not load the files modified since the last run, like a watermark?</b></summary>

A watermark works for rows because a row has a time that never changes. A file's modified time changes when someone fixes it, and a run that fails halfway leaves no safe "last time". A log keeps one answer for each file, so a missed or stopped run catches up by itself.

</details>

<details>
<summary><b>What about the Copy activity's Filter by last modified?</b></summary>

A pipeline's Copy activity can copy only files modified after a start time, often "five minutes before this run". That is a window, and a window keeps no memory. If a run is skipped, the files in the gap are never picked up. A file log has no gap.

</details>

<details>
<summary><b>Should the notebook move loaded files to an archive folder?</b></summary>

It could, and some teams do. It needs write access to storage, and your token is read-only on purpose. A file log needs no write access and keeps a history of each file's loads.

</details>

<details>
<summary><b>Would a trigger that fires when a file lands replace the log?</b></summary>

A trigger tells a run that something arrived. It doesn't tell the run which files are already loaded, or catch a run that failed. You still need a log. Triggers and schedules start a run. The log decides what the run loads.

</details>

<details>
<summary><b>What if a file is still being uploaded when the notebook runs?</b></summary>

The notebook can read a half-written file, and later load it again once its size and modified time change. The fingerprint and the replace make that safe. Some teams also skip files modified in the last few minutes.

</details>

<details>
<summary><b>Is there a Spark feature that does this for me?</b></summary>

A Spark streaming read with a checkpoint also remembers which files it has read. Session 36 covers streaming. The log you built is the same idea in a table you can query.

</details>

**Exam note.** DP-700 asks you to design and implement full and incremental loads, and to handle duplicate and late-arriving data. Today you saw why appending everything duplicates rows, why a log of names misses a changed file, and why a fingerprint with a per-file replace can be run again safely. An incremental load needs state for each file, and a write that is safe to repeat.

## References

- [Fabric — Create an Azure Data Lake Storage Gen2 shortcut](https://learn.microsoft.com/en-us/fabric/onelake/create-adls-shortcut)
- [Fabric — NotebookUtils file system utilities](https://learn.microsoft.com/en-us/fabric/data-engineering/notebookutils/notebookutils-file-system)
- [Fabric — Incrementally copy new and changed files by last modified date](https://learn.microsoft.com/en-us/fabric/data-factory/tutorial-incremental-copy-files-last-modified-date)
- [Azure — Create a storage account](https://learn.microsoft.com/en-us/azure/storage/common/storage-account-create)
- [Delta Lake — Selective overwrite with `replaceWhere`](https://docs.delta.io/latest/delta-batch.html#selective-overwrite)
- [Apache Spark 3.5 — Binary file data source and the `_metadata` column](https://spark.apache.org/docs/3.5.3/sql-data-sources-binaryFile.html)
- [Apache Spark 3.5 — JSON files, including `mode` and `columnNameOfCorruptRecord`](https://spark.apache.org/docs/3.5.3/sql-data-sources-json.html)
