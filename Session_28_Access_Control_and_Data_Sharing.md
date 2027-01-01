# Session 28 — Access Control and Data Sharing

**60 minutes · Workspace · Lakehouse · SQL analytics endpoint · Power BI report · External data sharing**

## A Viewer who can read every email

An eComSphere analyst needs sales by city and by product. The owner adds the analyst to the workspace as **Viewer**, the smallest workspace role.

| What the analyst needs | What the analyst can read as Viewer |
|---|---|
| 2 sales tables | 3 tables |
| 0 customer emails | 4 customer emails |

The extra table holds customer contact details. A workspace role covers every item in the workspace. How do you give the analyst exactly the two sales tables, and prove it by signing in as the analyst?

## The big picture

Access can be given at three sizes. Start with the smallest one that does the job.

| Way to give access | What it covers |
|---|---|
| **Workspace role** | Every item in the workspace |
| **Item share** | One item, such as one Lakehouse |
| **SQL grant** | One named table, through the SQL analytics endpoint |

```mermaid
flowchart LR
    W["Workspace role: all items"] --> I["Item share: one item"] --> T["SQL grant: one table"]
```

You give too much, see what leaks, and narrow it. Then you serve a report-only user, and share one table with another organization.

## Session agenda

| Time | Design question | What the exercise shows |
|---|---|---|
| 0–8 min | **What are we protecting?** | [Step 1](#step-1--create-the-workspace-and-tables) · Three tables. |
| 8–15 min | **Is Viewer safe?** | [Step 2](#step-2--add-the-analyst-as-viewer) · Emails are readable. |
| 15–21 min | **Is sharing one item enough?** | [Step 3](#step-3--share-only-the-lakehouse) · Still every table. |
| 21–27 min | **What does Read alone allow?** | [Step 4](#step-4--leave-only-read) · Connect, but no data. |
| 27–34 min | **How do we give two tables?** | [Step 5](#step-5--grant-the-two-gold-tables) · SQL grant. |
| 34–39 min | **How do we take access back?** | [Step 6](#step-6--review-and-revoke) · Revoke. |
| 39–51 min | **What about a report user?** | [Step 7](#step-7--share-a-report-without-sharing-the-data) · Fixed identity. |
| 51–60 min | **What about another company?** | [Step 8](#step-8--share-a-table-with-another-organization) · External share. |

## What you need

- A Fabric capacity (Trial or paid) and permission to create a workspace.
- A second user in your organization, called **the analyst** here. A Free Fabric license is enough for Steps 2–6.
- For Step 7, the analyst can view the report with a Free license on a Trial capacity. On a paid capacity smaller than F64, the analyst needs Pro, Premium Per User or their own trial.
- A private browser window, so that you stay signed in as the owner in the normal window.
- For Step 8 only, a second organization (tenant) with its own capacity.

If you don't have a second user, follow the analyst's results on the presenter's screen.

A **Cell** runs in a Spark notebook. A **Query** runs in the SQL analytics endpoint. Each one says who runs it.

---

## Exercise

<details>
<summary><b>Before the session — tenant admin: create the users and the second tenant</b></summary>

Learners: skip this block and go to Step 1.

**The analyst, in your own tenant.** Open the Microsoft Entra admin center, then **Users → New user → Create new user**.

| Field | Value |
|---|---|
| **User principal name** | `analyst` on your domain |
| **Display name** | `eComSphere Analyst` |
| **Password** | Note the generated password |

Leave every other setting as it is. Sign in once as the analyst in a private window, at `app.fabric.microsoft.com`, and set the new password. Don't select **Start trial**.

**External sharing settings, for Step 8.** In each tenant, open **Admin portal → Tenant settings → Export and sharing settings**.

| Tenant | Setting to enable |
|---|---|
| Yours | **External data sharing** |
| Second | **Users can accept external data shares** |

**The second tenant's capacity and Lakehouse.** An F0 capacity bills for each operation.

1. In the second tenant's Azure portal, search for **Microsoft Fabric** and select **Create**.
2. Choose a subscription, resource group, name and region, select size **F0**, add yourself as capacity administrator, then **Review + create → Create**.
3. In that tenant's Fabric portal, create a workspace `ws_partner_s28` on the F0 capacity.
4. In it, create a Lakehouse `lh_partner_s28` with **Lakehouse schemas** selected.

> [!CAUTION]
> Pause the F0 capacity after the session, in the Azure portal. Stored data can still be charged while it is paused.

</details>

### Step 1 — Create the workspace and tables

**Work in** · You (owner), Fabric portal and notebook · **Cell 01**

You need a workspace of your own, because you will change who can enter it. **Bronze** holds data as it arrived, including contact details. **Gold** holds the summaries that reporting needs.

| Table | Rows | Should the analyst read it? |
|---|---:|---|
| `bronze_customers` | 4 | No |
| `gold_sales_by_city` | 3 | Yes |
| `gold_sales_by_product` | 5 | Yes |

The names and addresses are made up.

1. In the left pane, select **Workspaces → + New workspace**.
2. Name it `ws_ecomsphere_s28`, choose your Fabric capacity under **Advanced**, and select **Apply**.
3. In the workspace, select **+ New item**, then **Lakehouse**.
4. Name it `lh_ecomsphere_s28`, leave **Lakehouse schemas** selected, and select **Create**.
5. On the ribbon, select **Open notebook → New notebook**, and name it `nb_s28_seed`.
6. Add **Cell 01** and run it. It writes the three tables.

**Cell 01 · Create the tables**

```python
from pyspark.sql import functions as F

def save(table, df):
    df.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(table)

def money(df):
    return df.withColumn("sales_amount", F.col("sales_amount").cast("decimal(14,2)"))

save("bronze_customers", spark.createDataFrame(
    [(1, "Asha", "asha@example.com", "90000-00001", "Pune"),
     (2, "Ravi", "ravi@example.com", "90000-00002", "Mumbai"),
     (3, "Meera", "meera@example.com", "90000-00003", "Delhi"),
     (4, "John", "john@example.com", "90000-00004", "Pune")],
    "customer_id int, full_name string, email string, phone string, city string"))

save("gold_sales_by_city", money(spark.createDataFrame(
    [("Pune", 2950), ("Delhi", 1950), ("Mumbai", 1400)],
    "city string, sales_amount int")))

save("gold_sales_by_product", money(spark.createDataFrame(
    [("Mechanical Keyboard", 2000), ("Wireless Mouse", 600), ("Headphones", 2400),
     ("USB Cable", 500), ("Laptop Stand", 800)],
    "product_name string, sales_amount int")))

display(spark.sql("""SELECT COUNT(*) AS cities, SUM(sales_amount) AS sales
FROM gold_sales_by_city"""))
```

**Expected:** **3** cities and **6,300.00**.

### Step 2 — Add the analyst as Viewer

**Work in** · You, then the analyst in a private window · **Query 01**

A **workspace role** is a person's level of access to everything in a workspace.

| Role | What it allows, in short |
|---|---|
| **Admin** | Everything, including managing all access |
| **Member** | Change content and share items |
| **Contributor** | Create, change and delete content |
| **Viewer** | Open items and read through SQL |

Contributor is too much for an analyst, who could delete the tables. Viewer looks safe. Predict: can a Viewer read the email addresses?

1. As owner, open the workspace `ws_ecomsphere_s28` and select **Manage access** at the top.
2. Select **Add people or groups**, enter the analyst's address, choose **Viewer**, and select **Add**.
3. In the private window, sign in as the analyst at `app.fabric.microsoft.com`.
4. Open **Workspaces** and select `ws_ecomsphere_s28`.
5. Open the item `lh_ecomsphere_s28` of type **SQL analytics endpoint**.
6. Select **New SQL query**, paste **Query 01**, and select **Run**.

> [!TIP]
> A new role applies at the next sign-in. If the workspace is missing, sign out of the private window and sign in again.

**Query 01 · Analyst: read customer contacts**

```sql
SELECT full_name, email, phone
FROM dbo.bronze_customers
ORDER BY customer_id;
```

**Expected:** four rows, starting with Asha, `asha@example.com`. The smallest workspace role still exposes every contact.

> [!NOTE]
> If a new table is not listed in the SQL analytics endpoint, refresh the endpoint's object list and wait a minute.

### Step 3 — Share only the Lakehouse

**Work in** · You, then the analyst · **Query 02**

An **item share** gives access to one item without any workspace role. Remove the role first. A role and a share add up, so the wider one would hide your test.

1. As owner, open **Manage access** in the workspace.
2. Open the role list next to the analyst and choose **Remove**.
3. In the workspace list, find `lh_ecomsphere_s28` of type **Lakehouse** and select its **Share** icon.
4. In **Grant people access**, enter the analyst's address.
5. Select **Read all with SQL analytics endpoint**. Leave the other boxes cleared.
6. Select **Grant**.
7. As the analyst, sign out and in again, open **OneLake** in the left pane, and open the SQL analytics endpoint of `lh_ecomsphere_s28`.
8. Run **Query 02** in a new SQL query.

**Query 02 · Analyst: read contacts through the share**

```sql
SELECT full_name, email
FROM dbo.bronze_customers
ORDER BY customer_id;
```

**Expected:** four rows again. The analyst now sees one item instead of the whole workspace, but still every table in it.

<details>
<summary><b>What the other share boxes grant</b></summary>

- **Read all with Apache Spark** lets the person read the files with Spark and OneLake tools.
- Sharing a Lakehouse never gives write access.

</details>

### Step 4 — Leave only Read

**Work in** · You, then the analyst · **Query 03**

**Read** lets a person find the item and connect to it. On its own it gives no table data. Predict: will the analyst's connection fail, or only the query?

1. As owner, select **...** next to the Lakehouse `lh_ecomsphere_s28`, then **Manage permissions**.
2. Under **Direct access**, select **...** next to the analyst, then **Remove ReadData**.
3. As the analyst, sign out and in again, and reopen the SQL analytics endpoint from **OneLake**.
4. Run **Query 03**.

> [!NOTE]
> **Read** must stay. Without it the connection itself fails.

**Query 03 · Analyst: try to read city sales**

```sql
SELECT city, sales_amount
FROM dbo.gold_sales_by_city
ORDER BY sales_amount DESC;
```

**Expected:** the endpoint opens, but the query fails with a permission error. The analyst has a way in and nothing to read.

### Step 5 — Grant the two Gold tables

**Work in** · You, SQL analytics endpoint, **Query 04** · then the analyst, **Queries 05 and 06**

`GRANT SELECT` is a SQL statement that lets one user read one named table. It works here because the endpoint checks SQL permissions by default. That setting is called **delegated identity mode**.

1. As owner, open the SQL analytics endpoint of `lh_ecomsphere_s28`.
2. Select **New SQL query** and paste **Query 04**.
3. Replace both addresses with the analyst's address, and select **Run**.

**Query 04 · Owner: grant the Gold tables**

```sql
GRANT SELECT ON dbo.gold_sales_by_city TO [analyst@yourdomain.com];
GRANT SELECT ON dbo.gold_sales_by_product TO [analyst@yourdomain.com];
```

4. As the analyst, run **Query 05**.

**Query 05 · Analyst: read city sales**

```sql
SELECT city, sales_amount
FROM dbo.gold_sales_by_city
ORDER BY sales_amount DESC;
```

**Expected:** Pune **2,950.00**, Delhi **1,950.00**, Mumbai **1,400.00**. Together they make 6,300.00.

5. As the analyst, run **Query 06**.

**Query 06 · Analyst: try the Bronze table**

```sql
SELECT full_name, email
FROM dbo.bronze_customers;
```

**Check your result.**

| Table | Before the grant | After the grant |
|---|---|---|
| `gold_sales_by_city` | Refused | 3 rows |
| `bronze_customers` | Refused | Refused |

The analyst now has exactly what the job needs. This is **least privilege**: the smallest access that does the work.

<details>
<summary><b>If the analyst still gets an error on a Gold table</b></summary>

- Check that the address in **Query 04** is exactly the analyst's sign-in name.
- Sign out and in again as the analyst.
- In delegated identity mode, the query reads the files as the item owner. The owner must still have access to the data.

</details>

### Step 6 — Review and revoke

**Work in** · You, then the analyst · **Queries 07–09**

Access that nobody reviews tends to grow. SQL keeps a list of its grants, and `REVOKE` takes one away. Product sales are no longer part of the analyst's work.

1. As owner, run **Query 07** in the SQL analytics endpoint, with the analyst's address.

**Query 07 · Owner: list the analyst's table grants**

```sql
SELECT OBJECT_NAME(p.major_id) AS table_name, p.permission_name, p.state_desc
FROM sys.database_permissions p
JOIN sys.database_principals u ON p.grantee_principal_id = u.principal_id
WHERE u.name = 'analyst@yourdomain.com' AND p.class = 1;
```

**Expected:** two rows, one `SELECT` grant for each Gold table.

2. Run **Query 08**, with the analyst's address.

**Query 08 · Owner: remove one grant**

```sql
REVOKE SELECT ON dbo.gold_sales_by_product FROM [analyst@yourdomain.com];
```

3. As the analyst, run **Query 09**.

**Query 09 · Analyst: read product sales**

```sql
SELECT product_name, sales_amount
FROM dbo.gold_sales_by_product;
```

**Expected:** a permission error, because the product grant is gone.

> [!IMPORTANT]
> SQL grants control the SQL analytics endpoint only. **Read all with Apache Spark**, or a Contributor role, reads the files directly and bypasses these grants. Review item permissions and workspace roles too.

### Step 7 — Share a report without sharing the data

**Work in** · You, Fabric portal · then the analyst

A manager wants a chart, not SQL. By default, a **Direct Lake** model reads the OneLake files as the person viewing the report. That is **single sign-on**, and it would mean giving the viewer access to the data.

A **fixed identity** changes this. The model reads the files as one saved account, and the viewer needs access only to the report and model.

#### 7a — Build the model and report

1. As owner, open the Lakehouse `lh_ecomsphere_s28` and select **New semantic model**.
2. Name it `sm_ecomsphere_s28`, select only `gold_sales_by_city`, and select **OK**.
3. In the workspace, select **...** next to the model, then **Settings**.
4. Expand **Gateway and cloud connections**. Under **Cloud connections**, open **Maps to** and select **Create a connection**.
5. Set the fields of **New connection**.

   | Field | Value |
   |---|---|
   | **Connection name** | `conn_s28_fixed` |
   | **Authentication method** | **OAuth 2.0**, then sign in as yourself |
   | Single sign-on check box | Cleared |

   Leave every other setting as it is.
6. Select **Create**.
7. In **Maps to**, choose `conn_s28_fixed`, and select **Apply**.

> [!IMPORTANT]
> If single sign-on stays on, the viewer's own data permissions apply, and the report fails for this analyst.

#### 7b — Share and test

1. Open the model `sm_ecomsphere_s28`, select **New report**, and add a **Table** visual with `city` and `sales_amount`.
2. Select **File → Save** and name the report `rpt_s28_sales` in `ws_ecomsphere_s28`.
3. Open the saved report, select **Share**, choose **Specific people**, enter the analyst, and copy the link.
4. In the workspace, select **...** next to the Lakehouse, then **Manage permissions**.
5. Next to the analyst, select **...**, then **Remove access**.
6. In the private window, sign in again as the analyst and open the report link.

**Expected:** the report shows Pune 2,950.00, Delhi 1,950.00, Mumbai 1,400.00, total **6,300.00**.

7. As the analyst, open **OneLake** in the left pane and look for `lh_ecomsphere_s28`.

**Expected:** the analyst can't open the Lakehouse. The report works without any permission on the data behind it.

<details>
<summary><b>Which account should be the fixed identity</b></summary>

This lab uses your own account to save time. In production, use a service principal or a workspace identity, so the report doesn't depend on one person.

</details>

### Step 8 — Share a table with another organization

**Work in** · You, Fabric portal · then a user in the second tenant

A delivery partner needs city sales. Adding them to your workspace would show them far too much, and a file copy goes out of date. **External data sharing** lets another tenant read your table in place, without copying it. Their Lakehouse gets a **shortcut**, a pointer to your data.

> [!CAUTION]
> Once another organization can read the table, your tenant's governance rules don't follow the data there. Share only what they are allowed to have.

#### 8a — You: create the share

1. As owner, select **...** next to the Lakehouse `lh_ecomsphere_s28`, then **External data share**.
2. In **New external data share**, select only `gold_sales_by_city`, then **Save and continue**.
3. Enter the partner user's email address and select **Send**.

#### 8b — Partner: accept and read

**Work in** · Partner user, in the second tenant

1. Open the share link and check the provider's name in the review dialog.
2. Select **Accept and select a location**.
3. Choose `lh_partner_s28`, select **Next**, choose **Tables**, and select **Apply**.
4. Open the SQL analytics endpoint of `lh_partner_s28`, and run **Query 10** in a new SQL query.

**Query 10 · Partner: total the shared table**

```sql
SELECT COUNT(*) AS cities, SUM(sales_amount) AS sales
FROM dbo.gold_sales_by_city;
```

**Expected:** **3** cities and **6,300.00**, read from your tenant.

> [!TIP]
> If the table isn't listed yet, refresh the object list in the endpoint and wait a minute.

<details>
<summary><b>Restart the lab</b></summary>

1. Delete the shortcut `gold_sales_by_city` in `lh_partner_s28`.
2. Remove the external share from the item's permission page in your tenant.
3. Remove the analyst from the report and model through **...** → **Manage permissions** on each.
4. Delete the report, model and connection.
5. In the SQL analytics endpoint, run `REVOKE SELECT ON dbo.gold_sales_by_city FROM [analyst@yourdomain.com];` with the analyst's address.
6. Run **Cell 01** again to restore the tables.
7. Pause the second tenant's capacity.

</details>

## Try these

1. A user is a Contributor and also has a SQL grant on one table only. How many tables can they read?
2. A report viewer gets a data error although the report is shared. Which two setups would fix it, and which gives less access?
3. A partner needs one table for a month. What would you share, and what would you remove afterwards?

## FAQ

<details>
<summary><b>Can SQL grants hide some rows or columns too?</b></summary>

Yes. Row and column security limit what is read inside a table. They are the next session's topic.

</details>

<details>
<summary><b>Is sharing a report enough to protect the data?</b></summary>

Only if the viewer has no other route to it. Check their workspace role, item permissions and SQL grants.

</details>

**Exam note.** For DP-700 and DP-600, choose access by size: **a workspace role covers every item, a share covers one item, and a SQL grant covers named objects.**

## References

- [Fabric — Roles in workspaces](https://learn.microsoft.com/en-us/fabric/fundamentals/roles-workspaces)
- [Fabric — Lakehouse sharing](https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-sharing)
- [Fabric — SQL granular permissions](https://learn.microsoft.com/en-us/fabric/data-warehouse/sql-granular-permissions)
- [OneLake — SQL analytics endpoint access modes](https://learn.microsoft.com/en-us/fabric/onelake/security/sql-analytics-endpoint-onelake-security)
- [Fabric — Direct Lake security](https://learn.microsoft.com/en-us/fabric/fundamentals/direct-lake-security-integration)
- [Fabric — External data sharing](https://learn.microsoft.com/en-us/fabric/governance/external-data-sharing-overview)
