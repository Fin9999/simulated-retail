-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 🔄 Task 3 — CDC with Delta MERGE
-- MAGIC
-- MAGIC **Objective:** Use JSON files from the Volume (`retail-pipeline`) to simulate
-- MAGIC incoming change records and apply them using Delta `MERGE`.
-- MAGIC Re-running should be **idempotent** — no duplicates.
-- MAGIC
-- MAGIC **Approach:** SCD Type 1 (overwrite) di Silver layer.
-- MAGIC SCD Type 2 akan dibangun di Task 4 (Gold layer - dim_customer).
-- MAGIC
-- MAGIC **Source data (Volume streams):**
-- MAGIC - `customers/stream_json/` — CDC events: NEW, UPDATE, DELETE
-- MAGIC - `orders/stream_json/` — New orders placed
-- MAGIC - `status/stream_json/` — Order status updates (placed → preparing → on the way → delivered)
-- MAGIC
-- MAGIC **Target tables:**
-- MAGIC - `main.silver.customers_cleaned` — customer CDC
-- MAGIC - `main.silver.transactions` — order status updates

-- COMMAND ----------

-- DESCRIBE HISTORY main.silver.customers_cleaned;
-- RESTORE TABLE main.silver.transactions TO VERSION AS OF 8;

-- COMMAND ----------

-- DESCRIBE HISTORY main.silver.transactions;
-- RESTORE TABLE main.silver.transactions TO VERSION AS OF 6;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3.1 — Load Incoming Customer Changes from JSON Volume
-- MAGIC
-- MAGIC Read all JSON files dari Volume menggunakan `read_files()`.
-- MAGIC **Deduplikasi** per `customer_id` — ambil hanya perubahan terbaru.
-- MAGIC Ini diperlukan karena satu customer bisa muncul di beberapa file JSON
-- MAGIC (misal: NEW di `00.json`, lalu DELETE di `01.json`).
-- MAGIC
-- MAGIC Tanpa dedup, Delta MERGE akan error:
-- MAGIC `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE`
-- MAGIC (Referensi: [Databricks Docs - Merge](https://docs.databricks.com/aws/en/delta/merge))

-- COMMAND ----------

-- Baca semua JSON files dari customer stream Volume
-- Deduplikasi: ambil hanya perubahan TERBARU per customer_id
CREATE OR REPLACE TEMP VIEW customer_changes AS
WITH raw_changes AS (
  SELECT
    address,
    city,
    CAST(customer_id AS STRING)   AS customer_id,
    email,
    name,
    operation,                     -- NEW, UPDATE, atau DELETE
    state,
    CAST(FROM_UNIXTIME(timestamp) AS TIMESTAMP) AS change_timestamp,
    zip_code
  FROM read_files(
    '/Volumes/databricks_simulated_retail_customer_data/v01/retail-pipeline/customers/stream_json/',
    format => 'json'
  )
),
ranked AS (
  SELECT *,
    ROW_NUMBER() OVER (
      PARTITION BY customer_id
      ORDER BY change_timestamp DESC,
        -- Prioritas jika timestamp sama: DELETE > UPDATE > NEW
        CASE operation WHEN 'DELETE' THEN 1 WHEN 'UPDATE' THEN 2 ELSE 3 END
    ) AS rn
  FROM raw_changes
)
SELECT
  address, city, customer_id, email, name,
  operation, state, change_timestamp, zip_code
FROM ranked
WHERE rn = 1;

-- COMMAND ----------

-- Preview: distribusi operation setelah dedup
SELECT operation, COUNT(*) AS cnt
FROM customer_changes
GROUP BY operation
ORDER BY operation;

-- COMMAND ----------

-- Lihat sample data
SELECT * FROM customer_changes LIMIT 10;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3.2 — MERGE Customer Changes into Silver (SCD Type 1)
-- MAGIC
-- MAGIC **Target:** `main.silver.customers_cleaned`
-- MAGIC
-- MAGIC | JSON Field   | → Target Column         |
-- MAGIC |--------------|-------------------------|
-- MAGIC | customer_id  | customer_id             |
-- MAGIC | name         | customer_name_raw       |
-- MAGIC | state        | state                   |
-- MAGIC | city         | city                    |
-- MAGIC | zip_code     | postcode                |
-- MAGIC | address      | street, ship_to_address |
-- MAGIC | timestamp    | valid_from_ISO          |
-- MAGIC | operation    | *(controls logic)*      |

-- COMMAND ----------

MERGE INTO main.silver.customers_cleaned AS target
USING customer_changes AS source
ON target.customer_id = source.customer_id

-- Handle DELETE: soft-delete dengan set valid_to_ISO ke timestamp perubahan
WHEN MATCHED AND source.operation = 'DELETE' THEN
  UPDATE SET
    target.valid_to_ISO = source.change_timestamp

-- Handle UPDATE: overwrite field yang berubah (SCD Type 1)
WHEN MATCHED AND source.operation = 'UPDATE' THEN
  UPDATE SET
    target.customer_name_raw = CAST(source.name AS STRING),
    target.state             = COALESCE(CAST(source.state AS STRING), target.state),
    target.city              = COALESCE(INITCAP(TRIM(source.city)), target.city),
    target.postcode          = COALESCE(CAST(source.zip_code AS STRING), target.postcode),
    target.street            = COALESCE(INITCAP(TRIM(source.address)), target.street),
    target.ship_to_address   = COALESCE(CAST(source.address AS STRING), target.ship_to_address),
    target.valid_from_ISO    = source.change_timestamp

-- Handle NEW: insert customer baru
WHEN NOT MATCHED AND source.operation = 'NEW' THEN
  INSERT (
    customer_id, tax_id, tax_code, customer_name_raw,
    state, city, postcode, street, number, unit,
    region, district, lon, lat, ship_to_address,
    valid_from_ISO, valid_to_ISO, units_purchased, loyalty_segment
  )
  VALUES (
    source.customer_id,
    NULL,                                            -- tax_id
    NULL,                                            -- tax_code
    CAST(source.name AS STRING),                     -- customer_name_raw
    COALESCE(CAST(source.state AS STRING), 'UNKNOWN'),
    COALESCE(INITCAP(TRIM(source.city)), 'UNKNOWN'),
    CAST(source.zip_code AS STRING),                 -- postcode
    COALESCE(INITCAP(TRIM(source.address)), 'UNKNOWN'),
    NULL,                                            -- number
    'UNKNOWN',                                       -- unit
    'UNKNOWN',                                       -- region
    'UNKNOWN',                                       -- district
    NULL,                                            -- lon
    NULL,                                            -- lat
    CAST(source.address AS STRING),                  -- ship_to_address
    source.change_timestamp,                         -- valid_from_ISO
    NULL,                                            -- valid_to_ISO (NULL = active)
    CAST(0 AS FLOAT),                                -- units_purchased
    CAST('0' AS STRING)                              -- loyalty_segment
  );

-- COMMAND ----------

-- 📊 CDC Summary Report: Customers
SELECT
  operation,
  operationMetrics.numTargetRowsInserted  AS rows_inserted,
  operationMetrics.numTargetRowsUpdated   AS rows_updated,
  operationMetrics.numTargetRowsDeleted   AS rows_deleted,
  operationMetrics.numSourceRows          AS total_source_rows,
  CONCAT(
    'CDC Summary: ',
    operationMetrics.numTargetRowsInserted, ' INSERT, ',
    operationMetrics.numTargetRowsUpdated,  ' UPDATE, ',
    operationMetrics.numTargetRowsDeleted,  ' DELETE'
  ) AS summary_message,
  timestamp AS executed_at
FROM (DESCRIBE HISTORY main.silver.customers_cleaned LIMIT 1)
WHERE operation = 'MERGE';

-- COMMAND ----------

-- Breakdown per operation type
SELECT
  operation,
  COUNT(*) AS jumlah_data,
  CONCAT('Sejumlah ', COUNT(*), ' data di-', operation) AS keterangan
FROM customer_changes
GROUP BY operation
ORDER BY operation;

-- COMMAND ----------

-- Verifikasi: total row setelah MERGE
SELECT COUNT(*) AS total_customers FROM main.silver.customers_cleaned;

-- COMMAND ----------

-- Verifikasi: sample customer yang terkena CDC
SELECT customer_id, customer_name_raw, city, state, postcode, valid_from_ISO, valid_to_ISO
FROM main.silver.customers_cleaned
WHERE customer_id IN (SELECT customer_id FROM customer_changes)
ORDER BY customer_id
LIMIT 20;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3.3 — Idempotency Test (Customers)
-- MAGIC
-- MAGIC Jalankan cell MERGE di atas **sekali lagi**. Hasilnya harus:
-- MAGIC - `rows_inserted` = 0 (NEW customers sudah ada → MATCHED → skip)
-- MAGIC - `rows_updated` = jumlah UPDATE + DELETE yang sama (re-apply)
-- MAGIC - Row count tidak bertambah setelah re-run
-- MAGIC
-- MAGIC **Note:** `customers_cleaned` sudah punya duplikat `customer_id` dari bronze
-- MAGIC (satu customer bisa punya beberapa record dengan beda alamat/valid_from).
-- MAGIC Yang kita cek adalah: **MERGE tidak menambah row baru saat di-run ulang.**

-- COMMAND ----------

-- Idempotency check: bandingkan 2 MERGE terakhir dari Delta History
-- Run kedua harus: rows_inserted = 0, rows_updated = sama, rows_deleted = 0
SELECT
  version,
  timestamp,
  operation,
  operationMetrics.numTargetRowsUpdated  AS rows_updated,
  operationMetrics.numTargetRowsInserted AS rows_inserted,
  operationMetrics.numTargetRowsDeleted  AS rows_deleted
FROM (DESCRIBE HISTORY main.silver.customers_cleaned)
ORDER BY version DESC
LIMIT 2;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ---
-- MAGIC ## 3.4 — Load Order & Status Changes from Volume
-- MAGIC
-- MAGIC **Orders stream:** data order baru yang masuk
-- MAGIC %md
-- MAGIC ## 3.4 — Load & Join Order + Status Streams from Volume
-- MAGIC
-- MAGIC Gabungkan kedua stream menjadi **satu source** sebelum MERGE:
-- MAGIC - **Orders stream** → data order baru (customer_id, order_id, order_timestamp)
-- MAGIC - **Status stream** → status terbaru per order (order_status, status_timestamp)
-- MAGIC
-- MAGIC JOIN berdasarkan `order_id`, lalu dedup per `order_id` (ambil status terbaru).

-- COMMAND ----------

-- Step 1: Load orders stream
CREATE OR REPLACE TEMP VIEW order_changes AS
SELECT
  CAST(customer_id AS STRING)   AS customer_id,
  CAST(order_id AS STRING)      AS order_id,
  CAST(FROM_UNIXTIME(order_timestamp) AS TIMESTAMP) AS order_timestamp,
  notifications
FROM read_files(
  '/Volumes/databricks_simulated_retail_customer_data/v01/retail-pipeline/orders/stream_json/',
  format => 'json'
);

-- COMMAND ----------

SELECT COUNT(*) AS total_orders FROM order_changes;

-- COMMAND ----------

SELECT * FROM order_changes LIMIT 10;

-- COMMAND ----------

-- Step 2: Load status stream
CREATE OR REPLACE TEMP VIEW status_changes AS
SELECT
  CAST(order_id AS STRING)      AS order_id,
  CAST(FROM_UNIXTIME(status_timestamp) AS TIMESTAMP) AS status_timestamp,
  order_status
FROM read_files(
  '/Volumes/databricks_simulated_retail_customer_data/v01/retail-pipeline/status/stream_json/',
  format => 'json'
);

-- COMMAND ----------

SELECT COUNT(*) AS total_status FROM status_changes;

-- COMMAND ----------

-- Preview: distribusi status
SELECT order_status, COUNT(*) AS cnt
FROM status_changes
GROUP BY order_status
ORDER BY cnt DESC;

-- COMMAND ----------

-- Step 3: Join orders + status → enriched source, dedup per order_id
-- Ambil hanya status terbaru per order_id (ROW_NUMBER)
CREATE OR REPLACE TEMP VIEW order_status_enriched AS
WITH joined AS (
  SELECT
    o.customer_id,
    o.order_id,
    o.order_timestamp,
    o.notifications,
    s.order_status,
    s.status_timestamp,
    ROW_NUMBER() OVER (
      PARTITION BY o.order_id
      ORDER BY s.status_timestamp DESC
    ) AS rn
  FROM order_changes o
  INNER JOIN status_changes s
    ON o.order_id = s.order_id
)
SELECT
  customer_id, order_id, order_timestamp, notifications,
  order_status, status_timestamp
FROM joined
WHERE rn = 1;

-- COMMAND ----------

-- Preview: enriched source sebelum MERGE
SELECT * FROM order_status_enriched LIMIT 10;

-- COMMAND ----------

SELECT
  order_status,
  COUNT(*) AS cnt
FROM order_status_enriched
GROUP BY order_status
ORDER BY cnt DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3.5 — MERGE Order Status Updates into Silver Transactions
-- MAGIC
-- MAGIC **Target:** `main.silver.transactions`
-- MAGIC
-- MAGIC **Source:** `order_status_enriched` (gabungan orders + status stream)
-- MAGIC
-- MAGIC Kolom `order_status` dan `status_timestamp` sudah didefinisikan
-- MAGIC di `CREATE TABLE` (`02_silver_layer.sql`) dengan default NULL.
-- MAGIC
-- MAGIC MERGE berdasarkan `order_number` = `order_id`.

-- COMMAND ----------

-- MERGE enriched order+status data ke transactions
MERGE INTO main.silver.transactions AS target
USING order_status_enriched AS source
ON target.order_number = source.order_id

-- Update status + timestamp jika matched
WHEN MATCHED THEN
  UPDATE SET
    target.order_status      = source.order_status,
    target.status_timestamp  = source.status_timestamp,
    target._created_at       = current_timestamp();

-- COMMAND ----------

-- 📊 CDC Summary: Transactions Status Update
SELECT
  operation,
  operationMetrics.numTargetRowsUpdated   AS rows_updated,
  operationMetrics.numSourceRows          AS total_source_rows,
  CONCAT(
    'Status CDC: ',
    operationMetrics.numTargetRowsUpdated, ' transactions ter-UPDATE status'
  ) AS summary_message,
  timestamp AS executed_at
FROM (DESCRIBE HISTORY main.silver.transactions LIMIT 1)
WHERE operation = 'MERGE';

-- COMMAND ----------

-- Verifikasi: distribusi status di transactions setelah MERGE
SELECT
  order_status,
  COUNT(*) AS jumlah
FROM main.silver.transactions
GROUP BY order_status
ORDER BY jumlah DESC;

-- COMMAND ----------

-- Verifikasi: sample transactions yang sudah punya status
SELECT order_number, order_date, product_name, order_status, status_timestamp
FROM main.silver.transactions
WHERE order_status IS NOT NULL
ORDER BY status_timestamp DESC
LIMIT 20;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3.6 — Idempotency Test (Transactions)
-- MAGIC
-- MAGIC Jalankan cell MERGE status di atas **sekali lagi**. Hasilnya harus:
-- MAGIC - `rows_updated` = jumlah yang sama (re-apply nilai yang sama)
-- MAGIC - `rows_inserted` = 0 (tidak ada row baru)
-- MAGIC - Status tidak berubah (karena data source sama)
-- MAGIC
-- MAGIC **Note:** `order_number` punya duplikat dari Task 2 — karena grain-nya
-- MAGIC "one row per line item" (satu order bisa punya banyak products).

-- COMMAND ----------

-- Idempotency check: bandingkan 2 operasi terakhir dari Delta History
-- Run kedua harus: rows_inserted = 0, rows_updated = sama
SELECT
  version,
  timestamp,
  operation,
  operationMetrics.numTargetRowsUpdated  AS rows_updated,
  operationMetrics.numTargetRowsInserted AS rows_inserted,
  operationMetrics.numTargetRowsDeleted  AS rows_deleted
FROM (DESCRIBE HISTORY main.silver.transactions)
ORDER BY version DESC
LIMIT 2;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3.7 — View Delta History

-- COMMAND ----------

DESCRIBE HISTORY main.silver.customers_cleaned LIMIT 5;

-- COMMAND ----------

DESCRIBE HISTORY main.silver.transactions LIMIT 5;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## ✅ Task 3 Complete
-- MAGIC
-- MAGIC **CDC applied via Delta MERGE using `read_files()` from Volume:**
-- MAGIC
-- MAGIC | Target Table | Source | Operations |
-- MAGIC |---|---|---|
-- MAGIC | `main.silver.customers_cleaned` | `customers/stream_json/` | NEW → INSERT, UPDATE → overwrite (SCD1), DELETE → soft-delete |
-- MAGIC | `main.silver.transactions` | `status/stream_json/` | UPDATE order_status on matching order_number |
-- MAGIC
-- MAGIC **Key features:**
-- MAGIC - ✅ Uses `read_files()` to read JSON from Databricks Volume
-- MAGIC - ✅ Source deduplicated with `ROW_NUMBER()` per Databricks best practice
-- MAGIC - ✅ Idempotent — re-running produces no duplicate records
-- MAGIC - ✅ SCD Type 1 in Silver — SCD Type 2 will be built in Task 4 (Gold dim_customer)
