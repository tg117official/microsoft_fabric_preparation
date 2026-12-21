# Session 21 — Running Loads Unattended

**60 minutes · Lakehouse · Notebook · Pipeline · Schedule · OneLake event trigger**

## What you will build

A supplier sends product reviews throughout the day. Create one pipeline that picks up new or changed files, records what happened on each run, and can start while nobody is watching.

A **pipeline** runs the load notebook. A **schedule** starts that pipeline at regular times. A **OneLake event trigger** starts it in response to activity in storage, such as a file arriving. All three ways of starting the load use the same pipeline.

```mermaid
flowchart LR
    M["Select Run"] --> P["Start pipeline"]
    S["Scheduled time"] --> P
    E["File event"] --> P
    P --> B["Run notebook and scan inbox"]
    B -->|Valid file| R["Write Bronze and file log"]
    B -->|Missing column| X["Record the error and fail the run"]
```

The **file log** answers “Which versions of these files have already loaded?” The **run log** answers “What happened this time?” A run can succeed and load zero files if everything in the folder is already up to date.

**Approaches, one after the other**

| Approach | What it does | What you see | What it still can't do |
|---|---|---|---|
| **1. Run by hand.** Step 2. | You select **Run**. | 6 rows. | Run when you are away. |
| **2. Run on a schedule.** Step 3. | The pipeline runs every 5 minutes. | 11 rows without selecting **Run**. A later run loads 0 files. | React as soon as a file arrives. |
| **3. Run when a file arrives.** Step 4. | An upload starts the pipeline. | 13 rows, with the file name in the run log. | Catch an event it missed. |
| **4. Use both.** Step 5. | The trigger loads new files. The schedule catches what was missed and reports failures. | A bad file fails the run and rows stay at 13. The fixed file: 15 rows. | Tell you that a file you expected never came. |

## Exercise map

Use a Fabric workspace on an active Trial or paid capacity where you can create items, and a plain-text editor. You’ll upload small CSV files directly into OneLake.

| Time | Step | What you will check |
|---|---|---|
| 0–10 min | [1. Prepare the Lakehouse and notebooks](#step-1--create-the-lakehouse-and-the-notebooks) | Where files land and where load results are stored |
| 10–16 min | [2. Run by hand](#step-2--build-the-pipeline-and-run-it-by-hand) | Whether the pipeline can load a file and save the result |
| 16–28 min | [3. Run on a schedule](#step-3--run-the-pipeline-on-a-schedule) | Whether a clock-based run finds a new file |
| 28–40 min | [4. Run when a file arrives](#step-4--run-the-pipeline-when-a-file-arrives) | Whether an upload starts the pipeline |
| 40–49 min | [5. Handle a bad file](#step-5--handle-a-bad-file) | How to spot the error, correct the input and verify recovery |
| 49–52 min | [6. Stop automatic runs](#step-6--turn-everything-off) | Whether both automatic start paths are off |
| 52–60 min | [7. Choose an ingestion tool](#step-7--choose-an-ingestion-tool) | Which tool fits each requirement |

Use the numbered labels in this lab to find Python cells. CSV blocks go in your text editor. The trigger expression goes in the pipeline activity.

## Exercise

### Step 1 — Create the Lakehouse and the notebooks

**Who:** you.  
**Starting state:** an empty workspace for today.  
**Why:** every run, however it starts, uses the same folder, load notebook, and tables.

Create the inbox and two notebooks. Add Cells **01–04** to `nb_s21_load`. The pipeline will run those cells in order. Add **Cell 05** to `nb_s21_check` so you can inspect the results after each run.

| Table | What it keeps |
|---|---|
| `dbo.bronze_review` | Review rows from the CSV files, with the source file and ingestion time |
| `meta.file_load_log` | The path, size and modified time of each successfully loaded file version |
| `meta.run_log` | The event file name when available, totals and any rejected file names |

1. In your workspace, select **+ New item**, then search for and select **Lakehouse**. Name it `lh_ecomsphere_s21`, leave **Lakehouse schemas** selected, and select **Create**.
2. In the **Explorer** pane, right-click **Files** and select **New subfolder**. Name it `inbox`.
3. On the ribbon, select **Open notebook → New notebook**. Rename it `nb_s21_load`.
4. Add **Cell 01 · Trigger parameter**. It gives the load notebook a place to receive the name from a file event.

**Cell 01 · Trigger parameter** · `nb_s21_load`

```python
trigger_file = ""
```

5. On **Cell 01**’s toolbar, select **...** (More commands) → **Toggle parameter cell**.  
   *A pipeline can then replace the value.*
6. Add **Cell 02 · Create the tables**. It prepares the three tables listed above when the pipeline first runs.

**Cell 02 · Create the tables** · `nb_s21_load`

```python
from pyspark.sql import functions as F

spark.sql("CREATE SCHEMA IF NOT EXISTS meta")
spark.sql("""
CREATE TABLE IF NOT EXISTS dbo.bronze_review (
    review_id INT, order_id INT, rating INT, _source_file STRING, _ingest_ts TIMESTAMP
) USING DELTA
""")
spark.sql("""
CREATE TABLE IF NOT EXISTS meta.file_load_log (
    file_path STRING, file_size BIGINT, file_modified TIMESTAMP, loaded_ts TIMESTAMP
) USING DELTA
""")
spark.sql("""
CREATE TABLE IF NOT EXISTS meta.run_log (
    run_ts TIMESTAMP, trigger_file STRING, files_loaded INT, rows_loaded BIGINT, bad_files STRING
) USING DELTA
""")
```

7. Add **Cell 03 · Load new or changed files**. It uses the file log to decide what to read. After it saves a file’s rows, it records that file version in the log.

| What the notebook finds | What it does |
|---|---|
| The same path, size and modified time as a logged file | Skips the file because that version was already loaded. |
| A new or changed file with the required columns | Writes that file’s rows to Bronze, replacing previous rows for the same file path. Then records the file version. |
| A file missing a required column | Records its name for the run log. Its rows stay out of Bronze. |

**Cell 03 · Load new or changed files** · `nb_s21_load`

```python
inbox = "Files/inbox"
required = ["review_id", "order_id", "rating"]

files = (
    spark.read.format("binaryFile").option("pathGlobFilter", "*.csv").load(inbox)
    .select(
        F.col("_metadata.file_path").alias("file_path"),
        F.col("_metadata.file_size").alias("file_size"),
        F.col("_metadata.file_modification_time").alias("file_modified"),
    )
    .where("file_size > 0")
)
logged = spark.table("meta.file_load_log").select("file_path", "file_size", "file_modified")
todo = files.join(logged, ["file_path", "file_size", "file_modified"], "left_anti").collect()

files_loaded, rows_loaded, bad_files = 0, 0, []

for f in todo:
    df = spark.read.option("header", True).csv(f.file_path)
    if not set(required) <= set(df.columns):
        bad_files.append(f.file_path.split("/")[-1])
        continue
    rows = df.select(
        *[F.col(c).cast("int").alias(c) for c in required],
        F.lit(f.file_path).alias("_source_file"),
        F.current_timestamp().alias("_ingest_ts"),
    )
    (rows.write.format("delta").mode("overwrite")
        .option("replaceWhere", f"_source_file = '{f.file_path}'")
        .saveAsTable("dbo.bronze_review"))
    (spark.createDataFrame([(f.file_path, f.file_size, f.file_modified)],
                           "file_path string, file_size long, file_modified timestamp")
        .withColumn("loaded_ts", F.current_timestamp())
        .write.format("delta").mode("append").saveAsTable("meta.file_load_log"))
    files_loaded += 1
    rows_loaded += df.count()
```

8. Add **Cell 04 · Log the run and fail on a bad file**. It saves the run totals and any bad file names first. If a file failed the header check, the cell then raises an error that you can see in Monitor.

**Cell 04 · Log the run and fail on a bad file** · `nb_s21_load`

```python
run = spark.createDataFrame(
    [(trigger_file or "", files_loaded, rows_loaded, ", ".join(bad_files))],
    "trigger_file string, files_loaded int, rows_loaded long, bad_files string",
)
run.withColumn("run_ts", F.current_timestamp()).write.format("delta").mode("append").saveAsTable("meta.run_log")

if bad_files:
    raise Exception("Missing columns in: " + ", ".join(bad_files))
```

9. Save `nb_s21_load`. Don't run it: the pipeline runs Cells **01–04**.
10. Go back to `lh_ecomsphere_s21`, select **Open notebook → New notebook**, and rename it `nb_s21_check`.
11. Add **Cell 05 · Check Bronze and the run log** to the check notebook and save it. Run it after the pipeline has created the tables.

**Cell 05 · Check Bronze and the run log** · `nb_s21_check`

```python
display(spark.sql("SELECT COUNT(*) AS rows_in_bronze FROM dbo.bronze_review"))
display(spark.sql("SELECT run_ts, trigger_file, files_loaded, rows_loaded, bad_files FROM meta.run_log ORDER BY run_ts DESC LIMIT 6"))
```

<details>
<summary><b>How the load stays safe to run again</b></summary>

- The file log holds each loaded file's path, size, and modified time. `left_anti` keeps only the files that are not in it.
- `replaceWhere` writes a file's rows in place of any rows that file already has. Loading a file twice does not double its rows.
- The log row is written after the rows. If a run stops between the two, the next run loads the file again and replaces the same rows.

This matters today because one upload can start more than one run.

</details>

### Step 2 — Build the pipeline and run it by hand

**Who:** you.  
**Starting state:** `lh_ecomsphere_s21` has an empty folder `Files/inbox`. `nb_s21_load` holds Cells **01–04** and `nb_s21_check` holds Cell **05**. Nothing has run.  
**Why:** the schedule and the trigger will start this same pipeline. This first run checks the file, the pipeline, and the saved output together.

1. In your text editor, create a file with the 7 lines below. Save it as `reviews_001.csv`.

```text
review_id,order_id,rating
5001,1001,5
5002,1002,4
5003,1003,5
5004,1004,3
5005,1005,4
5006,1006,2
```

> [!TIP]
> Notepad can add `.txt` to the name. In **Save as type**, choose **All files**.

2. In `lh_ecomsphere_s21`, right-click the folder **inbox**, select **Upload → Upload files**, choose `reviews_001.csv`, and select **Upload**.
3. In your workspace, select **+ New item**, search for **Pipeline**, and create `pl_s21_load`.
4. Add a **Notebook** activity to the canvas. On its **General** tab, set **Name** to `load_files`.
5. On its **Settings** tab, set the fields below.

   | Field | Value |
   |---|---|
   | **Workspace** | Your workspace |
   | **Notebook** | `nb_s21_load` |

   Leave every other setting as it is.
6. Select **Save**, then **Run**, on the **Home** tab.
7. Wait for the run to show **Succeeded** on the **Output** tab.  
   *The first notebook run also starts a Spark session, so it takes longer.*
8. Open `nb_s21_check`. Add **Cell 06 · View saved Bronze rows**, then run it to inspect five actual reviews.

**Cell 06 · View saved Bronze rows** · `nb_s21_check`

```python
display(spark.sql("""
SELECT *
FROM dbo.bronze_review
ORDER BY review_id
LIMIT 5
"""))
```

**Expected sample:** Review IDs `5001` through `5005`. Their source path ends in `reviews_001.csv`.

9. Run **Cell 05 · Check Bronze and the run log**.

**Expected:** Bronze has **6 rows**. The manual run shows **1 file** and **6 rows** loaded. `trigger_file` is empty because you started the pipeline with **Run**.

### Step 3 — Run the pipeline on a schedule

**Who:** you.  
**Starting state:** Bronze holds 6 rows. `pl_s21_load` has run once, by hand. `Files/inbox` holds `reviews_001.csv`.  
**Why:** a schedule runs the load when nobody is there.

Let the clock start the pipeline every five minutes. Upload a second file between runs. The next run should find it, and an empty run should report zero files.

> [!IMPORTANT]
> Set the end time about one hour from now. It is your safety net: the schedule stops even if you forget it.

1. Open `pl_s21_load`. On the **Home** tab, select **Schedule**, then **Add Schedule**.
2. Set the fields below.

   | Field | Value | Why |
   |---|---|---|
   | Schedule type | **Fixed schedule** | |
   | Repeat | By the minute, every 5 minutes | Short enough to watch in class |
   | Start date and time | Now | |
   | End date and time | One hour from now | The schedule stops by itself |
   | Time zone | Your own | |
   | **Failure notifications** | Your own work or school account, picked from the list | Sends an email when a scheduled run fails |

3. Select **Save**. Check that the schedule's switch is on.
4. In your text editor, create a file with the 6 lines below. Save it as `reviews_002.csv`.

```text
review_id,order_id,rating
5007,1007,5
5008,1008,4
5009,1009,4
5010,1010,5
5011,1004,4
```

5. In `lh_ecomsphere_s21`, right-click the folder **inbox**, select **Upload → Upload files**, choose `reviews_002.csv`, and select **Upload**. Don't run the pipeline.
6. Wait up to 5 minutes. In the left navigation, select **Monitor** and watch for a new run of `pl_s21_load`.
7. When the scheduled run shows **Succeeded**, run **Cell 05 · Check Bronze and the run log** in `nb_s21_check`.

**Expected:** Bronze reaches **11 rows**. Look for the run log row with **1 file** and **5 rows** loaded. Its `trigger_file` is empty because the clock started the run. A later run with the same inbox should load **0 files**.

8. Open `pl_s21_load`, select **Schedule**, and turn the schedule's switch off.

**Expected:** the switch is off.

<details>
<summary><b>What a schedule does not know</b></summary>

A schedule knows the time. It doesn't know whether a file has arrived. A file that lands just after a run waits for the next one. A run with nothing to load still uses capacity.

A shorter interval shortens the wait and adds more empty runs.

</details>

### Step 4 — Run the pipeline when a file arrives

**Why:** the load reacts to an upload instead of the clock. The trigger starts the same pipeline and passes the file name into the run log.

#### 4a — Pass the file name to the notebook

**Who:** you.  
**Starting state:** Bronze holds 11 rows. The schedule of `pl_s21_load` is off.

The notebook scans the inbox on every run. The file name in `trigger_file` helps you trace the event that started a run. A run with no file name in its event metadata uses an empty value.

1. Open `pl_s21_load` and select the `load_files` activity. Open its **Settings** tab.
2. Under **Base parameters**, select **+ New**. Set the fields below.

   | Field | Value |
   |---|---|
   | **Name** | `trigger_file` |
   | **Type** | **String** |
   | **Value** | Select **Add dynamic content** and paste the line below |

```text
@coalesce(pipeline()?.TriggerEvent?.FileName, '')
```

3. Select **Save** on the **Home** tab.  
   *The line gives the file name, or nothing when no file started the run.*

#### 4b — Create the trigger

**Starting state:** `pl_s21_load` is saved with the parameter `trigger_file`.

The event **subject** contains the path of the file involved. Filter it to the inbox so the trigger responds to arrivals in the intended folder.

> [!WARNING]
> Limit the trigger to `Files/inbox`. The load writes tables in the same Lakehouse. Without the filter, those writes can start the pipeline again and again.

1. On the **Home** tab of `pl_s21_load`, select **Trigger**. A **Set alert** panel opens.
2. Set the fields below, following the panel's screens.

   | Field | Value | Why |
   |---|---|---|
   | Source | **OneLake events** | |
   | Event types | **FileCreated** only | It covers a new file and an updated one |
   | Data source | `lh_ecomsphere_s21`, and the folder `Files/inbox` if the screen offers folders | |
   | **+ Filter** → field | The event's subject | The subject holds the file's path |
   | **+ Filter** → operator | Contains | |
   | **+ Filter** → value | `/Files/inbox/` | |
   | Condition | **On each event** | |
   | Action | Run the pipeline `pl_s21_load` | |
   | Save location | Your workspace | |
   | Item name | `tr_s21_inbox` | |

3. Select **Create**.
4. Open `tr_s21_inbox` from your workspace. If it is stopped, select **Start**.

> [!TIP]
> If the trigger is unavailable in your workspace, upload the file in Step 4c and continue to Step 5. The schedule will load it after you turn the schedule back on.

#### 4c — Upload a file and watch

**Starting state:** Bronze holds 11 rows. The schedule is off. `tr_s21_inbox` is running, if you could create it.

Leave the schedule off. This isolates the file trigger so you can see whether the upload alone starts the pipeline.

1. In your text editor, create a file with the 3 lines below. Save it as `reviews_003.csv`.

```text
review_id,order_id,rating
5012,1003,5
5013,1005,3
```

2. In `lh_ecomsphere_s21`, right-click the folder **inbox**, select **Upload → Upload files**, choose `reviews_003.csv`, and select **Upload**. Don't run the pipeline.
3. If the trigger is unavailable, continue to Step 5 after uploading the file. Otherwise, open **Monitor** and look for a new run of `pl_s21_load`.
4. When the event-driven run shows **Succeeded**, run **Cell 05 · Check Bronze and the run log** in `nb_s21_check`.

**Expected with a working trigger:** Bronze has **13 rows**. Find the run log row with `reviews_003.csv` under `trigger_file`, **1 file** loaded and **2 rows** loaded.

> [!TIP]
> **No new run after 3 minutes?** Check that `tr_s21_inbox` is running, and compare its filter with the subject of the events it receives. **A run started but `trigger_file` is empty?** The trigger worked, and the event did not pass the name.

> [!NOTE]
> One upload can raise more than one event. A later run should skip the completed file. If two runs overlap, you may see a concurrent-write error. Inspect the run history and confirm the Bronze total is 13.

> [!CAUTION]
> If new rows keep appearing in the run log with no upload, open `tr_s21_inbox` and select **Stop**. Then check the filter.

### Step 5 — Handle a bad file

**Who:** you.  
**Starting state:** the schedule is off. Bronze holds 13 rows and the trigger is running. If you could not create the trigger, Bronze holds 11 rows and `reviews_003.csv` is waiting in the inbox.  
**Why:** an unattended load fails when nobody is watching, so it has to report the failure and recover.

Turn the schedule back on as a backup for missed events. First make sure the three good files have loaded. Then send a file with a wrong header, find the failure in Monitor and correct the file in the inbox.

1. Open `pl_s21_load`, select **Schedule**, and turn the schedule’s switch on. Check that the end time is still in the future. If you took the Step 4 fallback, wait for the schedule to load `reviews_003.csv`, then run **Cell 05** and confirm Bronze has **13 rows** before adding the bad file.
2. In your text editor, save the three lines below as `reviews_004.csv`. Compare the header with the required columns before you upload it.

| Notebook expects | File contains | Decision |
|---|---|---|
| `review_id,order_id,rating` | `review_id,order_id,stars` | The required `rating` header is missing. Reject this file and keep it eligible for a later retry. |

```text
review_id,order_id,stars
5014,1006,4
5015,1007,5
```

3. In `lh_ecomsphere_s21`, right-click the folder **inbox**, select **Upload → Upload files**, choose `reviews_004.csv`, and select **Upload**.
4. In **Monitor**, wait for a run of `pl_s21_load` that shows **Failed**. Open it, select the failed `load_files` activity, and read the error.

**Expected:** the error includes `Missing columns in: reviews_004.csv`.

5. Run **Cell 05 · Check Bronze and the run log** in `nb_s21_check`.

**Expected:** `rows_in_bronze` 13, so nothing from the bad file got in. The newest run log row has `bad_files` `reviews_004.csv`.

6. Wait for a scheduled run to finish, then check the mailbox of the user selected under **Failure notifications**. If the failure you just inspected was scheduled, you can use that run.

**Expected:** The scheduled run shows **Failed**. Check for the email associated with that scheduled failure. Use Monitor to inspect runs started by the file trigger.

7. In your text editor, change `stars` to `rating` in the first line of `reviews_004.csv` and save. Upload it to **inbox** again under the same name. If you are asked about the existing file, choose to overwrite it.
8. When a new run shows **Succeeded**, run **Cell 05 · Check Bronze and the run log**.

**Expected:** `rows_in_bronze` 15. The fixed file loaded, and no one changed the pipeline.

<details>
<summary><b>Why one bad file fails every run until it is fixed</b></summary>

A bad file gets no row in the file log, so each run tries it again. Good files still load, because the run fails only after it has finished them.

The repeated failure is a reminder. It has a limit: Fabric turns a schedule off after repeated failures, typically 10 in a row. Fix the file soon, and check the schedule's switch afterwards.

A team that does not want repeated failures moves bad files to a separate folder and sends one alert.

</details>

### Step 6 — Turn everything off

**Who:** you.  
**Starting state:** the schedule is on. The trigger is running, if you created it.  
**Why:** the schedule and the trigger are two separate ways to start the pipeline, and every run uses capacity.

1. Open `pl_s21_load`, select **Schedule**, and turn the schedule's switch off.
2. If you created `tr_s21_inbox`, open it and select **Stop**.
3. In the workspace item list, select **...** next to `tr_s21_inbox`, then **Delete**.
4. If the workspace list shows an eventstream that was created with the trigger today, delete it the same way.

**Expected:** The schedule’s switch is off. If you created the trigger, it has been removed. Both automatic start paths from this exercise are now off.

### Step 7 — Choose an ingestion tool

**Who:** you.  
**Starting state:** a requirement, not a tool.  
**Why:** **when to run** and **how to move or transform data** are separate decisions. Start with what the business needs, then choose the tool.

| Tool | Choose it when | Keeps track of what is loaded |
|---|---|---|
| **Copy activity** in a pipeline | You need your own control of order, parameters, and checks | You build it |
| **Copy job** | You want to copy data, including only the changes, without building a pipeline | The Copy job does |
| **Dataflow Gen2** | You want to shape data by pointing and clicking | You set it up in the dataflow |
| **Notebook** | You need code for rules that the other tools can't express | You build it, like today's file log |
| **Shortcut** | The data can stay where it is and be read from there | Nothing is loaded |
| **Mirroring** | You want a continuously updated copy of a supported database, with no pipeline | Fabric does |
| **Eventstream** | Events arrive all the time and must be handled as they come | The stream does |

> [!NOTE]
> Mirroring for Azure Database for MySQL is in preview. It supports MySQL 8.0, and it doesn't support the Burstable compute tier.

1. For each requirement below, write down a tool and one reason. Then open the answer.

<details>
<summary><b>1. Twelve database tables load every night, and the team keeps its own audit table and watermarks.</b></summary>

A pipeline with a Copy activity and notebooks, started by a schedule. The team needs control of the order, the state, and the audit.

</details>

<details>
<summary><b>2. A supplier drops a file at any time, and it must be loaded soon after.</b></summary>

An event trigger that starts a pipeline with a notebook. Add a schedule as a safety net.

</details>

<details>
<summary><b>3. Analysts need a current copy of a supported database, with no changes to the data.</b></summary>

Mirroring. There is no pipeline or watermark to maintain.

</details>

<details>
<summary><b>4. Files already sit in Azure storage and must not be copied.</b></summary>

A shortcut. Fabric reads the files where they are.

</details>

<details>
<summary><strong>Reset the exercise</strong></summary>

1. Turn the schedule off and delete `tr_s21_inbox`, if either is still there.
2. In `lh_ecomsphere_s21`, delete the four files in **inbox**.
3. In `nb_s21_check`, add and run **Cell 07 · Reset the lab tables**. Use this cell only when you intend to drop the three practice tables.

**Cell 07 · Reset the lab tables** · `nb_s21_check`

```python
for table in ["dbo.bronze_review", "meta.file_load_log", "meta.run_log"]:
    spark.sql(f"DROP TABLE IF EXISTS {table}")
```

4. Delete **Cell 07** from the check notebook. Continue at Step 2 to run the lab again.

</details>

## Check your understanding

1. A file arrives one minute after a scheduled run. When is it loaded if there is no event trigger?
2. One upload starts two runs. Why are the rows not doubled?
3. Nothing arrives for two days. Which of your runs, if any, tells you?

## FAQ

<details>
<summary><b>Why not use only the trigger?</b></summary>

An event can be missed: the trigger may be stopped, or the file may already be in the folder when you create it. A scheduled run reads the folder and the file log, so it finds anything left over.

</details>

<details>
<summary><b>How would I know that an expected file never arrived?</b></summary>

Neither a schedule nor a trigger tells you. Add a check that runs on a schedule, reads the run log, and fails when no file has been loaded since the time you expected one.

</details>

<details>
<summary><b>Does the file name in the trigger decide what the notebook loads?</b></summary>

No. The notebook reads the whole folder and compares it with the file log. The name is recorded so you can see which event started the run.

</details>

<details>
<summary><b>Can the schedule and the trigger run at the same time?</b></summary>

Yes. Two runs can then try to write the same file, and one of them can fail with a concurrent write error. The next run finishes the work, because the file log decides what is left.

</details>

**Exam note.** DP-700 asks you to design schedules and event-based triggers, and to choose between Dataflow Gen2, a pipeline, and a notebook. A schedule starts a run by time. An event trigger starts a run because something happened. Neither one knows which data is already loaded.

## References

- [Fabric — Run, schedule, or use events to trigger a pipeline](https://learn.microsoft.com/en-us/fabric/data-factory/pipeline-runs)
- [Fabric — OneLake events](https://learn.microsoft.com/en-us/fabric/real-time-hub/explore-fabric-onelake-events)
- [Fabric — Set alerts on OneLake events](https://learn.microsoft.com/en-us/fabric/real-time-hub/set-alerts-fabric-onelake-events)
- [Fabric — Data movement decision guide](https://learn.microsoft.com/en-us/fabric/data-factory/decision-guide-data-movement)
- [Fabric — Job Scheduler and failure notifications](https://learn.microsoft.com/en-us/fabric/fundamentals/job-scheduler)
- [Fabric — Mirroring Azure Database for MySQL and supported compute tiers](https://learn.microsoft.com/en-us/fabric/mirroring/azure-database-mysql)
- [Fabric — MySQL Mirroring version and server limitations](https://learn.microsoft.com/en-us/fabric/mirroring/azure-database-mysql-limitations)
