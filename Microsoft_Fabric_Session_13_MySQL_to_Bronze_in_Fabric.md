# Session 13 — MySQL to Bronze in Microsoft Fabric

**60 minutes · Azure Database for MySQL Flexible Server · Fabric Data Factory · Lakehouse**

The eComSphere application stores its orders in MySQL. Your task is to bring those orders into Fabric, prove that the copy worked, and rerun it after the source team corrects an amount.

| Time | What you’ll do |
|---|---|
| 0–10 min | Identify what Fabric needs to connect and inspect the source |
| 10–25 min | Create the Fabric connection and configure the Copy activity |
| 25–40 min | Load the Bronze Delta table and reconcile the row counts |
| 40–55 min | Change one source order, rerun, and verify the new snapshot |
| 55–60 min | Discuss what changes for private databases and incremental loads |

[Azure setup](#azure-setup) · [Connect in Fabric](#connect-in-fabric) · [Verify the copy](#verify-the-copy) · [Rerun](#change-one-order-and-rerun) · [FAQ](#faq)

## What a database connection needs

| Element | For this lab | Why Fabric needs it |
|---|---|---|
| Connector | **Azure Database for MySQL** | Speaks to the managed MySQL source |
| Endpoint | Your server’s full DNS name, MySQL port `3306` | Identifies where to connect |
| Database and table | `ecomsphere` → `orders` | Identifies what to read |
| Authentication | **Basic** with `fabric_reader_s13` and its password | Identifies the database user |
| Authorization | `SELECT` on `ecomsphere.orders` | Gives that user permission to read this table |
| Network route and TLS | Approved cloud route, encrypted connection | Lets Fabric reach the source securely |

```mermaid
flowchart LR
    A["Fabric Copy activity"] --> B{"Can the cloud route reach MySQL?"}
    B -->|Yes| C["Cloud connection"]
    B -->|Private source| D["Gateway with a route"]
    C --> E["MySQL orders"]
    D --> E
```

The **connection** stores how Fabric reaches and authenticates to the source. The **Copy activity** uses that connection and specifies what to read and where to write.

---

## Azure setup

Use a prepared lab server if your class provides one. You’ll need its **server name**, **database name**, and **read-only credentials**, plus permission to use a Fabric workspace on active Trial or paid capacity. The database owner runs the seed script and the source update. Learners use the read-only account for the copy.

### Create the server if you need one

1. Open [Azure portal](https://portal.azure.com). Search for **Azure Database for MySQL Flexible Servers → Create**. If Azure asks for a deployment option, choose **Flexible server**.
2. On **Basics**, choose the subscription, a lab resource group, a unique server name, and a region. Use **MySQL 8.0**, **Development** workload, and a small **Burstable** size, such as **Standard_B1ms** where available. Choose a setting that includes **MySQL authentication**. Keep the admin credentials private.
3. On **Networking**, use **Public access (allowed IP addresses)** for the direct cloud route in this lab. **Add current client IP address** allows your machine to seed the source. Fabric runs the copy from a separate service, so it needs its own approved route. If the lab has no narrower approved route, **Allow public access from Azure services and resources within Azure to this server** is an option for a disposable server with synthetic data. It permits connection attempts from other Azure subscriptions too. Keep TLS enabled and use the read-only account for Fabric.
4. Select **Review + create → Create → Go to resource**. From **Overview**, copy the full hostname, such as `<server-name>.mysql.database.azure.com`. Use **Connect** for the MySQL client instructions. For an existing server, use **Networking → Save** to apply approved firewall changes.

### Seed the lab database

Connect as the database owner. The Azure **Overview → Connect** instructions provide the client options. For a MySQL command-line client, replace the example hostname and user below and use a trusted root CA bundle prepared from [Azure’s TLS guidance](https://learn.microsoft.com/en-us/azure/mysql/flexible-server/security-tls). Enter your password when prompted.

```bash
mysql --host=YOUR-SERVER.mysql.database.azure.com --port=3306 \
  --user=YOUR-MYSQL-ADMIN --password \
  --ssl-mode=VERIFY_IDENTITY --ssl-ca=azure-mysql-roots.pem
```

Run the SQL once in the **dedicated lab schema**. For a shared class, one person seeds the source. Later, that same person applies the live correction.

```sql
CREATE DATABASE IF NOT EXISTS ecomsphere;
USE ecomsphere;

CREATE TABLE orders (
    order_id INT NOT NULL PRIMARY KEY,
    customer_id INT NOT NULL,
    order_status VARCHAR(20) NOT NULL,
    total_amount DECIMAL(12,2) NOT NULL,
    last_modified DATETIME NOT NULL
        DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

INSERT INTO orders (order_id, customer_id, order_status, total_amount, last_modified)
VALUES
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

SELECT COUNT(*) AS source_rows FROM orders;
SELECT order_id, total_amount, last_modified FROM orders WHERE order_id = 1003;
```

**Expected in MySQL.** 10 rows. Order `1003` has amount `450.00` and timestamp `2026-12-09 09:02:00`.

Create the ingestion user as a separate step. MySQL returns a generated password. Store it privately and share access only through the lab’s approved channel. If your lab already has a read-only connection, use it.

```sql
CREATE USER 'fabric_reader_s13'@'%' IDENTIFIED BY RANDOM PASSWORD REQUIRE SSL;
GRANT SELECT ON ecomsphere.orders TO 'fabric_reader_s13'@'%';
SHOW GRANTS FOR 'fabric_reader_s13'@'%';
```

**Expected.** The account has `SELECT` on `ecomsphere.orders`. The server firewall still controls which networks can reach it.

---

## Connect in Fabric

### Create the Lakehouse and pipeline

1. In your Fabric workspace, open a training Lakehouse or select **+ New item → Lakehouse**, name it `lh_ecomsphere_s13`, keep the default schema settings, and select **Create**.
2. In the workspace, select **+ New item**, search for **Pipeline**, and create `pl_s13_mysql_orders`.
3. On the pipeline canvas, choose **Add pipeline activity → Copy activity**. You can also use **Activities → Copy data → Add to canvas**. Select the activity and name it `copy_orders_full` on **General**.

If you share one Lakehouse, give each learner a unique pipeline name and a unique target table. The examples use `bronze_orders_s13`. Use your assigned suffix in the destination and in every target query.

### Configure Source, Destination, and Mapping

| Tab | What to enter |
|---|---|
| **Source → Connection** | Select **More**, search for **Azure Database for MySQL**, and continue. Enter the full server hostname, database `ecomsphere`, and **Basic** credentials for `fabric_reader_s13`. Use port `3306` if the form asks for it. Use the cloud connection without a gateway for the approved direct route. Keep encryption enabled if the form exposes the setting. Test if offered, then select **Create**. |
| **Source → Use query** | Select **Table → orders**. Use **Preview data** where available. Look for order `1003` and the five source columns. |
| **Destination** | Choose the Lakehouse connection for `lh_ecomsphere_s13`. Set **Root folder → Tables**. Specify the new table `bronze_orders_s13` under `dbo`. Choose **Table action → Overwrite** for this dedicated snapshot table. |
| **Mapping** | Import schemas if needed and check that the five column names map one to one. Keep `total_amount` as a decimal and `last_modified` as a date/time column. |

Save and select **Run**. Confirm **Save and run** if prompted. Under **Output** below the canvas, open `copy_orders_full`. You can also find the activity under **Run → View run history**.

**Expected.** The activity succeeds, reads **10** rows, and copies **10** rows.

## Verify the copy

In the Lakehouse ribbon, select **Analyze data with → SQL analytics endpoint → New SQL query**. Run the checks below. If the table is missing or still shows old data, select **Refresh** in the endpoint’s Explorer toolbar and retry. You can also open **New SparkSQL Query** in the Lakehouse ribbon and run these two SELECT statements against the Lakehouse table.

```sql
SELECT COUNT(*) AS bronze_rows
FROM dbo.bronze_orders_s13;

SELECT order_id, total_amount, last_modified
FROM dbo.bronze_orders_s13
WHERE order_id = 1003;
```

| Check | Expected on the first run |
|---|---:|
| MySQL source count | 10 |
| Rows read in Copy output | 10 |
| Rows copied in Copy output | 10 |
| Current Bronze row count | 10 |
| Amount for order `1003` in Bronze | 450.00 |

---

## Change one order and rerun

The database owner makes the correction in MySQL. The copy account keeps read-only access.

```sql
UPDATE ecomsphere.orders
SET total_amount = 475.00,
    last_modified = '2026-12-09 10:30:00'
WHERE order_id = 1003;

SELECT order_id, total_amount, last_modified
FROM ecomsphere.orders
WHERE order_id = 1003;
```

Before rerunning Fabric, predict the Bronze amount. Then run the same pipeline with **Overwrite** and rerun the two Bronze queries.

| Checkpoint | MySQL amount | Bronze amount | Bronze rows |
|---|---:|---:|---:|
| After the first copy | 450.00 | 450.00 | 10 |
| After the source update, before the second copy | 475.00 | 450.00 | 10 |
| After the second copy | 475.00 | 475.00 | 10 |

**Expected on the second run.** The copy reads **10** and writes **10** again. Bronze shows order `1003` with timestamp `2026-12-09 10:30:00`. A full load reads the entire source table. Overwrite replaces the current Bronze snapshot with that result.

## Check your understanding

1. Why can a MySQL connection work from your laptop and fail from Fabric?
2. Why did the second copy read 10 rows when only one order changed?
3. If you switch to a query using `last_modified`, what happens when a source row is physically deleted?

## FAQ

**How would this work with private or on-premises MySQL?**  
Select the generic **MySQL database** connector and a preconfigured **standard on-premises data gateway** that can resolve and reach the source. Use the database hostname or address as seen from that gateway. The checklist and source-to-target validation still apply.

**Where do I start if the connection fails?**  
For a timeout, check server state, DNS, port, firewall, and the route from Fabric or the gateway. For an access-denied error, check the username, password, and source grants. For a certificate error, check the hostname and trusted root certificates.

**Is this change data capture?**  
This lab copies a full snapshot. A later load can read rows whose `last_modified` crossed a saved watermark, provided the source updates that column reliably. A physically deleted row disappears from that query. Capturing hard deletes requires a separate delete signal, a comparison against a complete snapshot, or a source and connector that support native CDC.

## References

- [Azure portal — Create a MySQL Flexible Server](https://learn.microsoft.com/en-us/azure/mysql/flexible-server/quickstart-create-server-portal)
- [Azure MySQL — Firewall rules](https://learn.microsoft.com/en-us/azure/mysql/flexible-server/security-how-to-manage-firewall-portal)
- [Azure MySQL — Create users and grant access](https://learn.microsoft.com/en-us/azure/mysql/flexible-server/security-how-to-create-users)
- [Fabric — Add and configure a Copy activity](https://learn.microsoft.com/en-us/fabric/data-factory/copy-data-activity)
- [Fabric — Azure Database for MySQL source](https://learn.microsoft.com/en-us/fabric/data-factory/connector-azure-database-for-mysql-copy-activity)
- [Fabric — Lakehouse destination and table actions](https://learn.microsoft.com/en-us/fabric/data-factory/connector-lakehouse-copy-activity)
- [Fabric — Copy activity monitoring](https://learn.microsoft.com/en-us/fabric/data-factory/monitor-copy-activity)
- [Fabric — Refresh SQL analytics endpoint metadata](https://learn.microsoft.com/en-us/fabric/data-engineering/sql-analytics-endpoint-metadata-sync)
- [Fabric — On-premises data gateway](https://learn.microsoft.com/en-us/fabric/data-factory/how-to-access-on-premises-data)

