-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 📦 Task 5 — Multi-Source Ingestion (v02)
-- MAGIC
-- MAGIC **Objective:**
-- MAGIC 1. Ingest 3 subsidiaries with different formats (CSV / JSON) directly from Databricks Volumes → unified bronze
-- MAGIC 2. Process `customer_changes_daily` JSON stream as SCD Type 2 into `dim_customer`
-- MAGIC 3. Route `business_daily_events` JSON stream to separate tables by event type
-- MAGIC
-- MAGIC **Methodology:** 100% Notebook SQL using `read_files()`

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5.1 & 5.2 — Read Volumes & Normalize into Unified Bronze Schema
-- MAGIC
-- MAGIC Baca file raw (CSV dan JSON) dari Volume lalu gabungkan (UNION ALL) ke dalam tabel `main.bronze.v02_subsidiary_orders`.
-- MAGIC
-- MAGIC _(Perhatikan kita menambahkan kolom metadata `_subsidiary`, `_format`, dan `_ingested_at`)_

-- COMMAND ----------

-- Langkah A: Buat tabel jembatan (bayangan) dari file CSV
CREATE OR REPLACE TEMP VIEW v_nso AS
SELECT * FROM read_files('/Volumes/databricks_simulated_retail_customer_data/v02/subsidiary_daily_orders/northstar_outfitters_orders/nso_orders_2025-11-01.json', format => 'json', header => true);

-- Langkah B: Baru Describe nama Bayangan tabelnya!
SELECT * FROM v_nso;
-- DESCRIBE TABLE v_nso;


-- COMMAND ----------

 -- Subsidiary 1: Bright Home (CSV format)
 CREATE OR REPLACE TABLE main.bronze.v02_bright_home_orders AS
 SELECT 
   *,
   'bright_home' AS _subsidiary, 
   'csv' AS _format, 
   current_timestamp() AS _ingested_at
 FROM read_files(
   '/Volumes/databricks_simulated_retail_customer_data/v02/subsidiary_daily_orders/bright_home_orders/', 
   format => 'csv', 
   header => true, 
   schema => 'subsidiary_id STRING, order_id STRING, order_timestamp TIMESTAMP, customer_id STRING, region STRING, country STRING, city STRING, channel STRING, sku STRING, category STRING, qty INT, unit_price DOUBLE, discount_pct DOUBLE, coupon_code STRING, total_amount DOUBLE, order_date DATE'
 );

-- COMMAND ----------

 -- Subsidiary 2: Lumina Sports (CSV format)
 CREATE OR REPLACE TABLE main.bronze.v02_lumina_sports_orders AS
 SELECT 
   *,
   'lumina_sports' AS _subsidiary, 
   'csv' AS _format, 
   current_timestamp() AS _ingested_at
 FROM read_files(
   '/Volumes/databricks_simulated_retail_customer_data/v02/subsidiary_daily_orders/lumina_sports_orders/', 
   format => 'csv', 
   header => true, 
   schema => 'subsidiary_id STRING, order_id STRING, order_timestamp TIMESTAMP, customer_id STRING, region STRING, country STRING, city STRING, channel STRING, sku STRING, category STRING, qty INT, unit_price DOUBLE, discount_pct DOUBLE, coupon_code STRING, total_amount DOUBLE, order_date DATE'
 );

-- COMMAND ----------

 -- Subsidiary 3: Northstar Outfitters (JSON format)
 CREATE OR REPLACE TABLE main.bronze.v02_northstar_orders AS
 SELECT 
   *,
   'northstar_outfitters' AS _subsidiary, 
   'json' AS _format, 
   current_timestamp() AS _ingested_at
 FROM read_files(
   '/Volumes/databricks_simulated_retail_customer_data/v02/subsidiary_daily_orders/northstar_outfitters_orders/', 
   format => 'json', 
   schema => 'subsidiary_id STRING, order_id STRING, order_timestamp TIMESTAMP, customer_id STRING, region STRING, country STRING, city STRING, channel STRING, sku STRING, category STRING, qty INT, unit_price DOUBLE, discount_pct DOUBLE, coupon_code STRING, total_amount DOUBLE, order_date DATE'
 );

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #UNION ALL SUBSIDIARIES

-- COMMAND ----------

-- Gabungkan 3 tabel Bronze anak perusahaan ke dalam 1 View Penyatuan (Unified View)
CREATE OR REPLACE VIEW main.bronze.v_all_subsidiary_orders AS
SELECT * FROM main.bronze.v02_bright_home_orders
UNION ALL
SELECT * FROM main.bronze.v02_lumina_sports_orders
UNION ALL
SELECT * FROM main.bronze.v02_northstar_orders;

-- COMMAND ----------

-- Uji coba menarik 5 data acak dari View Gabungan tersebut
SELECT * FROM main.bronze.v_all_subsidiary_orders
ORDER BY order_timestamp DESC
LIMIT 5;

-- COMMAND ----------

-- Uji coba menarik 5 data acak dari View Gabungan tersebut
SELECT * FROM main.bronze.v_all_subsidiary_orders
ORDER BY order_timestamp DESC
LIMIT 5;

-- COMMAND ----------

-- Verify the unified v02 bronze table
SELECT _subsidiary, _format, COUNT(*) AS row_count
FROM main.bronze.v02_subsidiary_orders
GROUP BY _subsidiary, _format
ORDER BY _subsidiary;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5.3 — Process `customer_changes_daily` & Apply SCD Type 2
-- MAGIC
-- MAGIC Baca JSON stream untuk *customer changes* harian, pastikan tidak ada data ganda berulang untuk ID yang sama dalam satu batch (kita ambil data terbarunya berdasar timestamp), lalu perbarui atau tambahkan pelanggan ke SCD.

-- COMMAND ----------

-- DBTITLE 1,Fix volume path for customer_changes_daily
-- Step 1: Tarik file JSON Stream ke Temp View secara langsung dengan deduplikasi ROW_NUMBER
CREATE OR REPLACE TEMP VIEW customer_changes_daily AS
WITH raw_changes AS (
  SELECT
    customer_id,
    -- Gabung first_name + last_name
    CONCAT(first_name, ' ', last_name) AS customer_name,
    city,
    loyalty_tier,
    operation,
    CAST(timestamp AS TIMESTAMP) AS change_timestamp
  FROM read_files('/Volumes/databricks_simulated_retail_customer_data/v02/customer_changes_daily', format => 'json')
),
deduplicated_changes AS (
  SELECT *,
    ROW_NUMBER() OVER (
      PARTITION BY customer_id
      ORDER BY change_timestamp DESC
    ) AS rn
  FROM raw_changes
)
SELECT * FROM deduplicated_changes WHERE rn = 1;

-- COMMAND ----------

-- Step 2: Hentikan (Expire) record lama bagi customer yang mengalami Update
MERGE INTO main.gold.dim_customer AS target
USING customer_changes_daily AS source
ON target.customer_id = source.customer_id
  AND target.is_current = TRUE
WHEN MATCHED AND source.operation IN ('update', 'new') THEN
  UPDATE SET
    target.valid_to    = source.change_timestamp,
    target.is_current  = FALSE,
    target._loaded_at  = current_timestamp();

-- COMMAND ----------

-- Step 3: Insert versi SCD Type 2 yang baru ke Dimensi Customer
INSERT INTO main.gold.dim_customer (
  customer_sk, customer_id, customer_name, state, city, postcode,
  street, street_number, region, district,
  longitude, latitude, ship_to_address,
  units_purchased, loyalty_segment,
  valid_from, valid_to, is_current, _loaded_at
)
SELECT
  -- Bangkitkan surrogate key (SK) baru  
  (SELECT COALESCE(MAX(customer_sk), 0) FROM main.gold.dim_customer) + ROW_NUMBER() OVER (ORDER BY source.customer_id),
  source.customer_id,
  TRIM(source.customer_name),
  NULL,                               -- state (tdk ada di JSON)
  INITCAP(TRIM(source.city)),
  NULL,                               -- postcode
  NULL, NULL, NULL, NULL,             -- street/number/region/district
  NULL, NULL, NULL,                   -- lon/lat/ship_to
  NULL,                               -- units_purchased
  source.loyalty_tier,                -- map loyalty_tier ke loyalty_segment
  source.change_timestamp,            -- valid_from
  CAST(NULL AS TIMESTAMP),            -- valid_to (NULL menandakan MASIH AKTIF)
  TRUE,                               -- is_current
  current_timestamp()
FROM customer_changes_daily source
WHERE source.operation IN ('update', 'new');

-- COMMAND ----------

-- Verify the insertion of Customer Changes
SELECT customer_id, customer_name, city, loyalty_segment, valid_from, valid_to, is_current
FROM main.gold.dim_customer
ORDER BY _loaded_at DESC
LIMIT 15;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5.4 — Read & Route `business_daily_events`
-- MAGIC
-- MAGIC Terdapat gabungan Event dalam 1 folder (Volume). Kita harus memisahkannya dan membuangnya ke tabel `events_store_ops`, `events_marketing`, atau `events_logistics` berdasarkan kolom pembagi `event_group`.

-- COMMAND ----------

-- Ambil seluruh data events masal dalam Temp View
CREATE OR REPLACE TEMP VIEW all_business_events AS
SELECT *
FROM read_files('/Volumes/databricks_simulated_retail_customer_data/v02/business_daily_events', format => 'json');

-- COMMAND ----------

-- Buat Tabel: events_store_ops
CREATE OR REPLACE TABLE main.bronze.events_store_ops AS
SELECT * FROM all_business_events 
WHERE event_group = 'store_ops';

-- Buat Tabel: events_marketing 
CREATE OR REPLACE TABLE main.bronze.events_marketing AS
SELECT * FROM all_business_events 
WHERE event_group = 'marketing';

-- Buat Tabel: events_logistics
CREATE OR REPLACE TABLE main.bronze.events_logistics AS
SELECT * FROM all_business_events 
WHERE event_group = 'logistics';

-- COMMAND ----------

-- Sumary Audit: Pastikan total Event terbagi sempurna ke 3 tabel Bronze
SELECT 'store_ops' AS event_group, COUNT(*) AS count_data FROM main.bronze.events_store_ops
UNION ALL
SELECT 'marketing', COUNT(*) FROM main.bronze.events_marketing
UNION ALL
SELECT 'logistics', COUNT(*) FROM main.bronze.events_logistics;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## ✅ Task 5 Complete
-- MAGIC
-- MAGIC **Multi-source ingestion beroperasi 100% dengan Databricks SQL Engine:**
-- MAGIC - `main.bronze.v02_subsidiary_orders` — Sukses membaca campuran berkas CSV & JSON
-- MAGIC - `main.gold.dim_customer` — File perubahan SCD Type 2 diolah per baris historis
-- MAGIC - `main.bronze.events_*` — Multi-routing tersalurkan otomatis ke 3 tabel berdasar jenis Event
