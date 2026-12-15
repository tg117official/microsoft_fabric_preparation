# Session 18 — ADLS File Ingestion to Bronze

**60 minutes · Azure Data Lake Storage Gen2 · Fabric pipeline · OneLake shortcut · Lakehouse · Notebook**

## Today at a glance

**The problem**

- Customer reviews arrive as JSON files in a storage account, not in MySQL.
- A plain copy puts the rows in a table, but nothing says which file a row came from. One bad line (a line that is not valid JSON) is easy to lose.

**What you build**

- A pipeline copy, so you see what it can't do.
- A shortcut to the storage folder, and a notebook that loads the files into a Bronze table. Each row carries its file name, and the bad line is kept and flagged.
- A check that matches the lines in each file to the rows in Bronze.

**Three approaches, one after the other**

| Approach | What it does | What you see | What it still can't do |
|---|---|---|---|
| **1. Copy the files.** Step 2. | A pipeline copies one file into a table, then all the files. | 6 rows land and no column names the file. Then the copy fails on the bad line. | Name the file or keep the bad line. It also makes a second copy of the data. |
| **2. Point to the files and load with the file name.** Steps 3–4. | A shortcut reaches the files in place. A notebook adds the file name. | 11 rows, with the file name. | Control the column types. Spark guesses them. |
| **3. Set the types, flag the bad line, and check.** Steps 5–7. | You set the types. The bad line is flagged. A check matches lines to rows. | 11 rows, 1 flagged. Then a new file: 13 rows from 3 files, every file matching. | Load only new files. Each run reads every file. That is Session 19. |

| Time | What you do | Section |
|---|---|---|
| 0–4 min | Read the plan | This page |
| 4–6 min | Create the Lakehouse | [Step 1](#step-1--create-the-lakehouse) |
| 6–20 min | Approach 1: copy the files | [Step 2](#step-2--copy-the-files-with-a-pipeline) |
| 20–25 min | Approach 2: create the shortcut | [Step 3](#step-3--create-the-shortcut) |
| 25–33 min | Approach 2: load with a notebook | [Step 4](#step-4--load-the-files-with-a-notebook) |
| 33–43 min | Approach 3: set the types | [Step 5](#step-5--set-the-types-and-flag-the-bad-line) |
| 43–49 min | Approach 3: match lines to rows | [Step 6](#step-6--match-lines-to-rows) |
| 49–60 min | A new file arrives | [Step 7](#step-7--add-a-new-file-and-load-again) |

## What you will build

| Object | What it is | Why it exists |
|---|---|---|
| `ecomsphere-feeds` | A container in an ADLS Gen2 storage account | Holds the review files in `customer_review_feed/2026-12-10/` |
| `lh_ecomsphere_s18` | A Lakehouse | One place for the shortcut, the notebook, and the tables |
| `pl_s18_copy_reviews` | A pipeline with one **Copy data** activity | Approach 1: copies the review files into `dbo.bronze_review_copy` |
| `customer_review_feed` | A shortcut under **Files** | Lets the Lakehouse read the storage folder without copying it |
| `nb_s18_bronze_reviews` | A notebook | Shows the tables, reads the files, and writes `dbo.bronze_customer_review_feed` |

| Term | What it means |
|---|---|
| **ADLS Gen2** | Azure Data Lake Storage Gen2: storage for files, with real folders. |
| **SAS token** | A time-limited key to one container, with only the permissions the owner chose. You never see the account key. |
| **Shortcut** | A pointer in your Lakehouse to data that stays where it is. Reading through it reads the storage account. |
| **Bad line** | A line in a file that is not valid JSON. |

<details>
<summary><b>If you took Session 17: what changed</b></summary>

- The source is files in a storage account, not a MySQL server. You need no database and no copy login.
- All Fabric objects are new and end in `_s18`.

</details>

## What you need

| Item | Value in this lesson | Where you get it |
|---|---|---|
| Fabric workspace | A workspace on an active Trial or paid capacity | Your own workspace, or the class workspace |
| Storage URL | `https://<account-name>.dfs.core.windows.net` | The storage owner |
| SAS token | For the container `ecomsphere-feeds`, with **Read**, **List**, and **Execute**, valid for the day | The storage owner |

The storage owner creates the storage and the token before the session, and adds one more file near the end. You only read the files. You can't change or delete them.

---

## Exercise

<details>
<summary><b>Before the session — storage owner: create the storage, the files, and the SAS token</b></summary>

**Who:** the storage owner, once for the whole class. Learners skip this block: get the storage URL and the SAS token from the owner, then go to [Step 1](#step-1--create-the-lakehouse).  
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
   | **Basics** | **Storage account name** | 3 to 24 lowercase letters and numbers, such as `ecomspherefeeds` plus a few digits | Must be unique across Azure. It becomes part of the URL. |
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

**B — Create the container and upload the files**

1. Under **Data storage**, select **Containers**, then **+ Container**. In **Name**, enter `ecomsphere-feeds`. Leave every other setting as it is. Select **Create**.
2. Open the container. Select **Add directory** and name it `customer_review_feed`. Open it. Select **Add directory** again, name it `2026-12-10`, and open it.
3. Save the two files below on your computer, with exactly these names. They are JSON Lines files: one JSON object on each line.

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

4. In the folder `2026-12-10`, select **Upload**. Select both files. Select **Upload**.

**Expected:** the folder holds two files. On your computer, `reviews_001.json` has 6 lines and `reviews_002.json` has 5.

**C — Create the SAS token**

> [!CAUTION]
> A SAS token works like a password for the container. Set a short expiry, and don't paste it into a chat, a screenshot, or a recording.

1. Go up to the container `ecomsphere-feeds`. In the left menu, under **Settings**, select **Shared access tokens**.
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

### Step 1 — Create the Lakehouse

**Who:** you.  
**Starting state:** an empty workspace for today. You have the storage URL and the SAS token from the storage owner.  
**Why:** the pipeline writes into it, the shortcut sits in it, and the notebook reads and writes through it.

1. In your workspace, select **+ New item**, then search for and select **Lakehouse**.
2. Set the fields below, then select **Create**.

   | Field | Value | Why |
   |---|---|---|
   | Name | `lh_ecomsphere_s18` | |
   | **Lakehouse schemas** | Leave selected | Schemas let you name tables `dbo.<table>` |
   | **Sensitivity label** | Leave as it is, if the list appears | |

**Expected:** the Lakehouse opens with empty **Tables** and **Files** folders.

### Step 2 — Copy the files with a pipeline

**Why:** a pipeline copy is the first thing most people reach for. Run it on one file, then on all of them, to see what it gives you and what it leaves out.

#### 2a — Set up the copy

**Who:** you.  
**Starting state:** `lh_ecomsphere_s18` is empty. The storage folder holds two files: 6 and 5 lines, 11 lines in total.

1. In your workspace, select **+ New item**, search for **Pipeline**, and create `pl_s18_copy_reviews`.
2. On the **Activities** tab, select **Copy data**, then **Add to canvas**. On **General**, name it `copy_reviews`. Leave the other **General** settings as they are.
3. On **Source**, open the **Connection** list. Select **More**, search for **Azure Data Lake Storage Gen2**, and select it. Set the fields below, then select **Connect**.

   | Field | Value |
   |---|---|
   | **URL** | The storage URL, starting `https://`. It ends in `.dfs.core.windows.net`. |
   | **Connection name** | `adls_ecomsphere_s18` |
   | **Authentication kind** | **Shared Access Signature (SAS)** |
   | SAS token | The token from the storage owner |

> [!IMPORTANT]
> Use the `dfs` address, not the `blob` address. Both the connection and the shortcut need the `dfs` endpoint.

> [!NOTE]
> **Test connection** can show a red `testconnection` error even when the connection works. Don't stop. **Preview data** in item 5 and the run in 2b show whether the files can be read.

4. Still on **Source**, set the fields below. This first run reads one file, `reviews_001.json`, as a baseline.

   | Field | Value | Why |
   |---|---|---|
   | **File path type** | **File path** | Reads exactly the file you name |
   | **File system** | `ecomsphere-feeds` | The container only |
   | **Directory** | `customer_review_feed/2026-12-10` | The folder inside the container. Keep the underscores. |
   | **File name** | `reviews_001.json` | |
   | **File format** | **JSON**. Leave its **Settings** as they are. | The defaults are no compression and UTF-8, which match these files |
   | **Advanced** | Leave as it is | |

> [!TIP]
> If **Preview data** or the run says `invalid container name customer_review_feed`, Fabric read the directory as the container. Put only `ecomsphere-feeds` in **File system**, and put the folder path in **Directory**.

5. Select **Preview data**.

**Expected:** 6 rows, with `review_id` 5001 to 5006.

6. On **Destination**, set the fields below. For the table, select **Edit** to show the schema and table boxes.

   | Field | Value | Why |
   |---|---|---|
   | **Connection** | The Lakehouse `lh_ecomsphere_s18` | |
   | **Root folder** | **Tables** | |
   | Schema box | `dbo` | The Lakehouse's default schema |
   | Table box | `bronze_review_copy` | |
   | **Table action** | **Overwrite** | You can run the copy again without adding rows twice |
   | **Advanced** | Leave as it is | |

7. Leave **Mapping** empty and leave **Settings** as it is.

#### 2b — Run the baseline copy

**Starting state:** `copy_reviews` reads `reviews_001.json` and writes to `dbo.bronze_review_copy`. The table doesn't exist yet.

> [!TIP]
> If the copy asks for a mapping, open **Mapping**, select **Import schemas**, and run again.

1. Select **Save**, then **Run**. Wait until the run ends.

**Expected:** the run shows **Succeeded**.

#### 2c — Read the saved table in a notebook

**Starting state:** the run succeeded, so `dbo.bronze_review_copy` exists.  
**Why:** a successful run says the copy finished, not what it wrote. Look at the rows first, then count them.

1. Open `lh_ecomsphere_s18`. In the Lakehouse ribbon, select **Open notebook → New notebook**. Rename it `nb_s18_bronze_reviews`.  
   *The Lakehouse is attached, so `dbo.bronze_review_copy` points into it. You use this notebook for the rest of the session.*
2. Paste the code below into the first cell and run it. It shows 5 rows of the table the copy wrote.

```python
display(spark.sql("SELECT * FROM dbo.bronze_review_copy LIMIT 5"))
```

**Expected:** 5 rows. The columns are `review_id`, `order_id`, `customer_id`, `product_id`, `rating`, `review_text`, and `review_ts`. No column names the file. Which 5 of the 6 rows you see can vary.

3. Go back to the pipeline. In the **Output** tab, select the `copy_reviews` activity name. Write down the rows read and the rows written.

**Expected:** 6 rows read and 6 rows written. `reviews_001.json` has 6 lines.

#### 2d — Copy all the files and read the error

1. In the pipeline, select `copy_reviews` and go to **Source**. Change the fields below.

   | Field | Value | Why |
   |---|---|---|
   | **File path type** | **Wildcard file path** | Reads every file that matches |
   | **File system** | `ecomsphere-feeds` | The container |
   | **Wildcard folder path** | `customer_review_feed/2026-12-10` | |
   | **Wildcard file name** | `*.json` | |
   | **Recursively** | Leave selected | |

2. Select **Save**, then **Run**. Wait until the run ends.
3. In the **Output** tab, open the error message for `copy_reviews`.

**Expected:** the run shows **Failed**, with the error `JsonInvalidDataFormat` on `reviews_002.json`.

The cut-off record starts on line 3. It never closes, so the parser reads on, and only at the start of line 4 finds text that can't continue it. That is why the error points at line 4, not line 3.

4. Go back to `nb_s18_bronze_reviews` and run the first cell again. A failed run may have left the table as it was, or removed it. This shows which.

   | What you see | What to do |
   |---|---|
   | 5 rows | Go on to Step 3. |
   | An error that the table can't be found, or no rows | In the pipeline, set **Source** back to the baseline in 2a item 4. Select **Save**, then **Run**. When it shows **Succeeded**, run the first cell again. It now shows 5 rows. |

> [!NOTE]
> Leave `reviews_002.json` as it is. The copy stops at the first bad line. The notebook route in Step 4 keeps that line instead of stopping.

<details>
<summary><b>What this approach can't do</b></summary>

- **It doesn't say where a row came from.** Nobody can tell which file a row belongs to. You can't replay one file or find the bad one.
- **It stops at a bad line.** One cut-off line stopped the copy of every file, and you can't keep that line.
- **It makes a second copy of the data.** If someone fixes a file, the table is out of date until the pipeline runs again.
- **It decides the table's shape for you.** The pipeline maps the columns, and you get what it chose.

</details>

### Step 3 — Create the shortcut

**Who:** you.  
**Starting state:** `lh_ecomsphere_s18` holds `bronze_review_copy` with its 6 rows. **Files** is empty. The connection `adls_ecomsphere_s18` exists.  
**Why:** a shortcut lets Fabric read the files where they are. There is no second copy to keep in step.

1. Open `lh_ecomsphere_s18`. In the **Explorer** pane, right-click the **Files** folder and select **New shortcut**.
2. Under **External sources**, select **Azure Data Lake Storage Gen2**.
3. Set the fields below, then select **Next**.

   | Field | Value |
   |---|---|
   | **URL** | The storage URL |
   | **Connection** | `adls_ecomsphere_s18` |

> [!TIP]
> If the **Connection** list is empty, select **Create new connection** and enter the same values as in Step 2: the URL, the name `adls_ecomsphere_s18`, **Shared Access Signature (SAS)**, and the token.

4. Expand the container `ecomsphere-feeds`. Select the checkbox next to the folder `customer_review_feed`. Select **Next**.  
   *Point at a folder, not at the container itself.*
5. Check that the shortcut name is `customer_review_feed`. To change it, select the pencil icon. Select **Create**.
6. In **Files**, expand `customer_review_feed`, then `2026-12-10`.

**Expected:** `2026-12-10` shows `reviews_001.json` and `reviews_002.json`. Nothing was copied.

> [!TIP]
> If the folder list is empty, check that the SAS token has **List** and **Execute**, and that it has not expired.

<details>
<summary><b>What a shortcut does and doesn't do</b></summary>

A shortcut is a pointer. When a notebook reads a file through it, Fabric reads the storage account, using your SAS token. The files are not stored in OneLake.

- If someone adds a file to the storage folder, the shortcut shows it at once.
- If the SAS token expires, reads through the shortcut fail until the owner issues a new token and you update the connection.
- The shortcut can only read what the token allows. Here that is read and list.

</details>

### Step 4 — Load the files with a notebook

**Who:** you.  
**Starting state:** `Files/customer_review_feed/2026-12-10/` shows `reviews_001.json` (6 lines) and `reviews_002.json` (5 lines) through the shortcut. `nb_s18_bronze_reviews` is open with one cell from Step 2. The Bronze table doesn't exist yet.  
**Why:** a notebook can add the name of each file to its rows, and the pipeline copy couldn't. Here, Spark guesses the column types from the data. That guess is called **schema inference**.

1. In `nb_s18_bronze_reviews`, add a second cell below the first. Paste the code below and run it. It reads the two files, which are JSON Lines files, and prints the schema Spark guessed.  
   *The Lakehouse is attached, so the path `Files/...` points into it.*

```python
from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")

feed_path = "Files/customer_review_feed/2026-12-10/*.json"

raw = spark.read.json(feed_path)
raw.printSchema()
```

**Expected:** eight columns, in alphabetical order. `_corrupt_record` is `string`. `customer_id`, `order_id`, `product_id`, `rating`, and `review_id` are `long`. `review_text` is `string`. `review_ts` is `string`, not a timestamp.

2. Add a third cell. Paste the code below and run it. It adds two **lineage columns**, which say where a row came from and when it loaded: `_source_file` (the file) and `_ingest_ts` (the load time). It then writes the Bronze table, replacing it if it exists.

```python
bronze = (
    spark.read.json(feed_path)
    .select("*", F.col("_metadata.file_path").alias("_source_file"))
    .withColumn("_ingest_ts", F.current_timestamp())
)

(bronze.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("dbo.bronze_customer_review_feed"))
```

3. Add a fourth cell. Paste the code below and run it. It shows 5 rows of the table you just wrote.

```python
display(spark.sql("SELECT * FROM dbo.bronze_customer_review_feed LIMIT 5"))
```

**Expected:** 5 rows. The columns are the eight Spark guessed, in alphabetical order, then `_source_file` (the full path of the file) and `_ingest_ts` (the load time). `review_ts` is text. Which 5 rows you see can vary. If one row is null in every column except `_corrupt_record`, that is the bad line.

4. Add a fifth cell. Paste the code below and run it. It counts the rows in each file, using the file name at the end of `_source_file`.

```python
display(spark.sql("""
SELECT regexp_extract(_source_file, '[^/]+$', 0) AS file_name,
       COUNT(*) AS rows_in_bronze
FROM dbo.bronze_customer_review_feed
GROUP BY 1
ORDER BY 1
"""))
```

**Expected:** 2 rows. `reviews_001.json` has 6 rows. `reviews_002.json` has 5 rows: 4 good lines and the bad one. That is 11 rows, one for each line in the files.

<details>
<summary><b>How the file name gets into each row</b></summary>

Spark gives every file source a hidden column named `_metadata`. Its `file_path` field holds the path of the file that a row was read from. The hidden column isn't in `select("*")`, so the code asks for it by name with `F.col("_metadata.file_path")`.

`_ingest_ts` is the time the notebook ran. Every row of one run has about the same value. Where `file_path` begins depends on where the file lives, so the query keeps only the part after the last `/`.

`overwrite` replaces the rows. When the columns or their types change between runs, Delta refuses unless `overwriteSchema` allows it. The next step changes the types, so the option is there.

</details>

### Step 5 — Set the types and flag the bad line

**Who:** you.  
**Starting state:** `dbo.bronze_customer_review_feed` holds 11 rows. `review_ts` is text. The ids are `long`.  
**Why:** a schema that Spark guesses can change from one load to the next. You write it down, so the types are the same every time. This is an **explicit schema**. The bad line stays in the table as a row, and it is flagged.

1. In `nb_s18_bronze_reviews`, select the second cell and replace its code with the code below. Run it. It writes down the types for each column and adds `_corrupt_record`, the column that receives the raw text of a bad line.

```python
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, TimestampType

spark.conf.set("spark.sql.session.timeZone", "UTC")

feed_path = "Files/customer_review_feed/2026-12-10/*.json"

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

2. Select the third cell and replace its code with the code below. Run it. It reads the files with your schema, keeps bad lines instead of stopping, adds the same two lineage columns, and rewrites the Bronze table.

```python
bronze = (
    spark.read.schema(review_schema)
    .option("mode", "PERMISSIVE")
    .json(feed_path)
    .select("*", F.col("_metadata.file_path").alias("_source_file"))
    .withColumn("_ingest_ts", F.current_timestamp())
)

(bronze.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("dbo.bronze_customer_review_feed"))
```

3. Run the fourth cell again. It shows 5 rows of the rewritten table.

**Expected:** 5 rows. The columns are now in the order you wrote, and `review_ts` shows as a timestamp. Which 5 rows you see can vary. If one row is null in every column except `_corrupt_record`, that is the bad line.

4. Select the fifth cell and replace its code with the code below. Run it. It prints the table's schema and counts the rows and the flagged rows.

```python
bronze_table = spark.table("dbo.bronze_customer_review_feed")
bronze_table.printSchema()
print("rows:", bronze_table.count())
print("flagged rows:", bronze_table.filter("_corrupt_record IS NOT NULL").count())
```

**Expected:** ten columns: `review_id`, `order_id`, `customer_id`, `product_id`, and `rating` as `integer`; `review_text` as `string`; `review_ts` as `timestamp`; `_corrupt_record` and `_source_file` as `string`; `_ingest_ts` as `timestamp`. Then `rows: 11` and `flagged rows: 1`.

5. Add a sixth cell. Paste the code below and run it. It shows the flagged row.

```python
display(
    bronze_table.filter("_corrupt_record IS NOT NULL")
    .select(F.regexp_extract("_source_file", "[^/]+$", 0).alias("file_name"), "_corrupt_record")
)
```

**Expected:** 1 row. `file_name` is `reviews_002.json`. `_corrupt_record` holds the raw text of review 5009, which ends after `"Arrived late but fine."` with no closing brace.

<details>
<summary><b>What <code>PERMISSIVE</code> does with a bad line, and what the schema changes</b></summary>

`PERMISSIVE` is the default read mode. A bad line doesn't stop the load. Spark puts its raw text in `_corrupt_record` and sets every other column of that row to null. The column exists only if your schema contains it. When Spark guessed the schema, it added the column by itself.

The other modes are `DROPMALFORMED`, which drops the bad line without a trace, and `FAILFAST`, which stops the load. Here the line is kept, so a person can see it and fix the source.

| Column | Step 4 (Spark guessed) | Step 5 (you wrote) |
|---|---|---|
| `review_id`, `order_id`, `customer_id`, `product_id`, `rating` | `bigint` | `int` |
| `review_ts` | `string` | `timestamp` |

With a guessed schema, a file whose values look different, such as a rating written as `"5"`, can change a column's type from one load to the next. The timestamps have no time zone, so the notebook reads them as UTC.

</details>

### Step 6 — Match lines to rows

**Who:** you.  
**Starting state:** `dbo.bronze_customer_review_feed` holds 11 rows. 1 row is flagged. The two files hold 6 and 5 lines.  
**Why:** a load that ran without an error can still be wrong. To **reconcile** is to match what the source holds to what the target holds. If every file's lines match its rows in Bronze, nothing was lost and nothing was added.

1. In `nb_s18_bronze_reviews`, add a new cell at the bottom. Paste the code below and run it. It counts the lines in each file by reading the files as plain text. It counts the rows in each file in Bronze. It puts the two counts side by side.

```python
spark.read.text("Files/customer_review_feed/2026-12-10/*.json").select("_metadata.file_path").createOrReplaceTempView("file_lines")

display(spark.sql("""
SELECT regexp_extract(COALESCE(l.file_path, b._source_file), '[^/]+$', 0) AS file_name,
       l.n AS lines_in_file, b.n AS rows_in_bronze, l.n = b.n AS match
FROM (SELECT file_path, COUNT(*) AS n FROM file_lines GROUP BY 1) l
FULL OUTER JOIN (SELECT _source_file, COUNT(*) AS n FROM dbo.bronze_customer_review_feed GROUP BY 1) b
  ON l.file_path = b._source_file
ORDER BY 1
"""))
```

**Expected:** 2 rows. Every line became a row, including the bad line in `reviews_002.json`.

| file_name | lines_in_file | rows_in_bronze | match |
|---|---|---|---|
| `reviews_001.json` | 6 | 6 | true |
| `reviews_002.json` | 5 | 5 | true |

<details>
<summary><b>What a mismatch would tell you</b></summary>

| What you see | What it means |
|---|---|
| `lines_in_file` is larger than `rows_in_bronze` | Lines were dropped. Look for `DROPMALFORMED`, or a load that read fewer files. |
| `rows_in_bronze` is larger than `lines_in_file` | Rows were added twice, for example by a load that appended without clearing. |
| A file has `lines_in_file` but a null `rows_in_bronze` | The file was never loaded. |

The check reads the files as text, so it doesn't depend on whether the JSON parsed. That's why it can find a line that the load lost.

</details>

### Step 7 — Add a new file and load again

**Why:** files keep arriving. You see what a shortcut does when one appears, and what a rerun does to Bronze.

#### 7a — Storage owner: add the third file

**Who:** the storage owner, once.  
**Starting state:** the folder `customer_review_feed/2026-12-10` in the container holds two files.

1. Save the file below on your computer as `reviews_003.json`, with 2 lines.

<details>
<summary><b>reviews_003.json: 2 lines</b></summary>

```text
{"review_id": 5012, "order_id": 1003, "customer_id": 203, "product_id": 105, "rating": 5, "review_text": "Second order, same quality.", "review_ts": "2026-12-11T08:05:00"}
{"review_id": 5013, "order_id": 1005, "customer_id": 204, "product_id": 101, "rating": 3, "review_text": "Runs half a size small.", "review_ts": "2026-12-11T08:50:00"}
```

</details>

2. In the folder `2026-12-10`, select **Upload**. Select `reviews_003.json`. Select **Upload**.

**Expected:** the folder holds three files.

#### 7b — You: load again

**Who:** you.  
**Starting state:** Bronze holds 11 rows from 2 files. The storage folder now holds 3 files.

1. Open `lh_ecomsphere_s18`. In **Files**, select the folder `2026-12-10`, then **Refresh**.

**Expected:** the folder lists `reviews_001.json`, `reviews_002.json`, and `reviews_003.json`. You didn't run a copy: the shortcut reads the folder itself.

2. Open `nb_s18_bronze_reviews`. Select **Run all**.  
   *This rereads all three files and rewrites the Bronze table.*
3. Add a new cell at the bottom. Paste the code below and run it. It matches lines to rows for every file.

```python
spark.read.text("Files/customer_review_feed/2026-12-10/*.json").select("_metadata.file_path").createOrReplaceTempView("file_lines")

display(spark.sql("""
SELECT regexp_extract(COALESCE(l.file_path, b._source_file), '[^/]+$', 0) AS file_name,
       l.n AS lines_in_file, b.n AS rows_in_bronze, l.n = b.n AS match
FROM (SELECT file_path, COUNT(*) AS n FROM file_lines GROUP BY 1) l
FULL OUTER JOIN (SELECT _source_file, COUNT(*) AS n FROM dbo.bronze_customer_review_feed GROUP BY 1) b
  ON l.file_path = b._source_file
ORDER BY 1
"""))
```

**Expected:** 3 rows. Every file matches.

| file_name | lines_in_file | rows_in_bronze | match |
|---|---|---|---|
| `reviews_001.json` | 6 | 6 | true |
| `reviews_002.json` | 5 | 5 | true |
| `reviews_003.json` | 2 | 2 | true |

4. Add another cell. Paste the code below and run it. It counts the rows and the flagged rows in Bronze.

```python
bronze_table = spark.table("dbo.bronze_customer_review_feed")
print("rows:", bronze_table.count())
print("flagged rows:", bronze_table.filter("_corrupt_record IS NOT NULL").count())
```

**Expected:** `rows: 13` and `flagged rows: 1`. The two new reviews arrived, and the first 11 rows are the same as before.

<details>
<summary><b>Why this rerun is safe, and what it costs</b></summary>

The load uses `overwrite`, so each run rebuilds the table from every file in the folder. Running it twice gives the same table. Nothing is added twice.

The cost grows with the folder. After a year of daily folders, every run would read every file. Loading only the files that are new since the last run is Session 19.

</details>

### Start again

1. **Storage owner:** in the container, delete `reviews_003.json` from the folder `2026-12-10`.
2. **Fabric:** open `nb_s18_bronze_reviews` and select **Run all**. Bronze goes back to 11 rows.
3. To repeat Step 2, open `lh_ecomsphere_s18`, right-click `bronze_review_copy` under **Tables → dbo**, and select **Delete**. In the pipeline, set **Source** back to the baseline in 2a.
4. To repeat Step 3, right-click the shortcut `customer_review_feed` under **Files** and select **Delete**. This removes the pointer only. The files stay in storage.

## Check your understanding

1. A colleague asks which file review 5003 came from. What can you tell them from the copy table, and what can you tell them from Bronze?
2. Review 5009 became a row with every column null except `_corrupt_record`. Why keep that row, and what would you lose with `DROPMALFORMED`?
3. A shortcut worked yesterday and today its folder lists nothing. The files are still in storage. Which two things do you check first?

## FAQ

<details>
<summary><b>Should I use a shortcut or copy the files?</b></summary>

A shortcut gives you access to files where they are. It's quick to set up, nothing goes stale, and you don't pay for storage twice. But every read goes back to the storage account.

A load into a Delta table makes the data yours. You can add lineage columns, set the types, and read it fast. So the usual pattern is both: a shortcut to reach the files, and a load that makes the Bronze table.

</details>

<details>
<summary><b>The shortcut shows an error or an empty folder. What do I check?</b></summary>

- **The SAS token has expired.** Ask the owner for a new one and update the connection.
- **The token lacks a permission.** An ADLS Gen2 shortcut needs at least **Read**, **List**, and **Execute**.
- **The URL is the wrong kind.** It must be the `dfs` address, not the `blob` address.
- **The account has no hierarchical namespace.** Shortcuts to ADLS Gen2 need it.
- **A firewall blocks Fabric.** A storage account behind a firewall needs a trusted-access setting that the owner configures.

</details>

<details>
<summary><b>Why does <code>_source_file</code> hold a long path?</b></summary>

The full path says exactly where a row came from, which helps when a file name repeats in another folder. The queries here keep only the file name so the results are easy to read.

</details>

<details>
<summary><b>What about the other two file feeds?</b></summary>

`product_catalog_feed` and `order_event_log` follow the same pattern: a shortcut, a load with lineage columns and a written schema, and a check of lines against rows. Each has its own folder and its own schema.

</details>

**Exam note.** DP-700 asks you to ingest and transform batch data, including OneLake shortcuts and ingestion by using pipelines, and to identify and resolve shortcut errors. Today a pipeline copied one file and then stopped at the bad line in the next, a shortcut reached the files in place, and a notebook made the Bronze table with a lineage column and a written schema. A shortcut gives access to data where it lives. The Bronze load makes a Delta copy that carries lineage.

## References

- [Fabric — Create an Azure Data Lake Storage Gen2 shortcut](https://learn.microsoft.com/en-us/fabric/onelake/create-adls-shortcut)
- [Fabric — OneLake shortcuts](https://learn.microsoft.com/en-us/fabric/onelake/onelake-shortcuts)
- [Fabric — Set up your Azure Data Lake Storage Gen2 connection](https://learn.microsoft.com/en-us/fabric/data-factory/connector-azure-data-lake-storage-gen2)
- [Fabric — Configure Azure Data Lake Storage Gen2 in a copy activity](https://learn.microsoft.com/en-us/fabric/data-factory/connector-azure-data-lake-storage-gen2-copy-activity)
- [Fabric — Configure Lakehouse in a copy activity](https://learn.microsoft.com/en-us/fabric/data-factory/connector-lakehouse-copy-activity)
- [Fabric — JSON format in Data Factory](https://learn.microsoft.com/en-us/fabric/data-factory/format-json)
- [Azure — Create a storage account](https://learn.microsoft.com/en-us/azure/storage/common/storage-account-create)
- [Apache Spark 3.5 — JSON files, including `mode` and `columnNameOfCorruptRecord`](https://spark.apache.org/docs/3.5.3/sql-data-sources-json.html)
- [Apache Spark 3.5 — Generic file source options and the `_metadata` column](https://spark.apache.org/docs/3.5.3/sql-data-sources-generic-options.html)
