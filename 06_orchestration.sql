-- Databricks notebook source
-- MAGIC %md
-- MAGIC # ⚙️ Task 6 — Orchestration (Pedoman Data Quality)
-- MAGIC
-- MAGIC **Objective:** Run critical Data Quality (DQ) checks on the Bronze Layer and Multi-Source Ingestion data before allowing the pipeline to proceed.
-- MAGIC
-- MAGIC **This notebook is built strictly following the guidelines from `pedoman.sty`**, specifically focusing on finding errors early in the pipeline without relying on PySpark.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Number of Empty Values (Pedoman Metric #2)
-- MAGIC
-- MAGIC *"Empty values often indicate that important information is missing... focus on data fields that significantly contribute to overall value."*

-- COMMAND ----------

-- CHECK 1.1: Absolute Zero Tolerance for Primary Keys (Legacy Files from 01_bronze_layer)
-- main.bronze.sales sekarang TEPAT memeriksa order_date
SELECT 
  assert_true(customer_id IS NOT NULL AND order_date IS NOT NULL, 'customer_id or order_date cannot be null'), 
  customer_id, 
  order_date 
FROM main.bronze.sales;

-- COMMAND ----------


-- main.bronze.sales_orders sekarang TEPAT memeriksa order_number
SELECT 
  assert_true(order_number IS NOT NULL AND customer_id IS NOT NULL, 'order_number or customer_id cannot be null'), 
  order_number, 
  customer_id 
FROM main.bronze.sales_orders;

-- COMMAND ----------


-- Create unified view for Subsidiary Orders (v02 files from 05_multi_source_ingestion)
-- Because 05_multi_source outputs 3 separate tables, we UNION them here for DQ checks
CREATE OR REPLACE TEMP VIEW v_all_v02_subsidiary_orders AS
SELECT * FROM main.bronze.v02_bright_home_orders
UNION ALL
SELECT * FROM main.bronze.v02_lumina_sports_orders
UNION ALL
SELECT * FROM main.bronze.v02_northstar_orders;

SELECT * FROM v_all_v02_subsidiary_orders LIMIT 100;

-- COMMAND ----------


-- CHECK 1.2: Vital columns in Multi-Source 
SELECT 
  assert_true(order_id IS NOT NULL AND subsidiary_id IS NOT NULL AND customer_id IS NOT NULL, 'vital keys cannot be null in v02'), 
  order_id, 
  subsidiary_id, 
  customer_id 
FROM v_all_v02_subsidiary_orders;


-- COMMAND ----------


-- CHECK 1.3: Evaluating completeness of essential fields (like zip codes/cities as mentioned in pedoman)
SELECT 
  assert_true(city IS NOT NULL AND country IS NOT NULL, 'Missing essential location data (city/country)'), 
  order_id, 
  city, 
  country 
FROM v_all_v02_subsidiary_orders;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Data Integrity / Orphan Records (Pedoman Metric #8)
-- MAGIC
-- MAGIC *"When critical linkages between data elements are missing, that data is said to lack integrity... An appropriate metric for data integrity would be the number of orphan records present in a database."*

-- COMMAND ----------

 -- CHECK 2.1: Orphan records in legacy Sales
 -- Ensures every sale points to a valid registered customer
 SELECT assert_true(COUNT(*) = 0, 'FAIL: Orphan records found in legacy sales (customer not in master Data)') 
 FROM main.bronze.sales s 
 LEFT ANTI JOIN main.bronze.customers c ON CAST(s.customer_id AS STRING) = CAST(c.customer_id AS STRING);

-- COMMAND ----------


 -- CHECK 2.2: Orphan records in legacy Sales Orders
 SELECT assert_true(COUNT(*) = 0, 'FAIL: Orphan records found in legacy sales_orders') 
 FROM main.bronze.sales_orders so 
 LEFT ANTI JOIN main.bronze.customers c ON CAST(so.customer_id AS STRING) = CAST(c.customer_id AS STRING);
-- (Note: We do not check Orphan Records for Subsidiary Orders here because their)
-- (customer data lives in a separate JSON stream (customer_changes_daily), not in legacy main.bronze.customers)


-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. The Ratio of Data to Errors / Basic Volumes (Pedoman Metric #1)
-- MAGIC
-- MAGIC Tracking the overall size of the dataset.

-- COMMAND ----------

-- Row count thresholds: Fail if data volume drops suddenly
SELECT assert_true(COUNT(*) >= 10, 'FAIL: main.bronze.customers minimal volume not met') FROM main.bronze.customers;
SELECT assert_true(COUNT(*) >= 10, 'FAIL: main.bronze.sales minimal volume not met') FROM main.bronze.sales;
SELECT assert_true(COUNT(*) >= 10, 'FAIL: v02 subsidiary_orders minimal volume not met') FROM v_all_v02_subsidiary_orders;

SELECT '✅ All Previous DQ checks passed!' AS status;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Business Rules & Data Transformation Errors (Pedoman Metric #3)
-- MAGIC
-- MAGIC *"If it contains an unexpected value that does not conform to business rules..."*

-- COMMAND ----------

-- CHECK 4.1: Business rules logic for transactions
SELECT 
  assert_true(unit_price >= 0, 'Price cannot be negative'), 
  order_id, 
  subsidiary_id, 
  unit_price 
FROM v_all_v02_subsidiary_orders;

SELECT 
  assert_true(qty >= 0, 'Quantity cannot be negative'), 
  order_id, 
  subsidiary_id, 
  qty 
FROM v_all_v02_subsidiary_orders;

SELECT '✅ Business Rule DQ checks passed! Pipeline is Safe!' AS final_status;
