# Databricks notebook source
# MAGIC %md
# MAGIC # 🥉 Task 1 — Land Raw Data (Bronze Layer)
# MAGIC
# MAGIC **Objective:** Explore the Delta Share catalog, create the `bronze` schema in Unity Catalog,
# MAGIC land all v01 tables with metadata columns, and profile the data.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1.1 — Explore Delta Share Catalog

# COMMAND ----------

# %sql
# -- List available shares
# SHOW SHARES;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Preview each shared table
# MAGIC SELECT * FROM databricks_simulated_retail_customer_data.v01.customers LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM databricks_simulated_retail_customer_data.v01.sales_orders LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM databricks_simulated_retail_customer_data.v01.sales LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Row counts & schema overview
# MAGIC SELECT 'customers' AS table_name, COUNT(*) AS row_count FROM databricks_simulated_retail_customer_data.v01.customers
# MAGIC UNION ALL
# MAGIC SELECT 'sales_orders', COUNT(*) FROM databricks_simulated_retail_customer_data.v01.sales_orders
# MAGIC UNION ALL
# MAGIC SELECT 'sales', COUNT(*) FROM databricks_simulated_retail_customer_data.v01.sales;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE databricks_simulated_retail_customer_data.v01.customers;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE databricks_simulated_retail_customer_data.v01.sales_orders;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE databricks_simulated_retail_customer_data.v01.sales;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1.2 — Create Bronze Schema in Unity Catalog

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS main

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS main.bronze
# MAGIC COMMENT 'Bronze layer — raw data landed from Delta Share with metadata';

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1.3 — Land Tables into Bronze (with metadata columns)
# MAGIC
# MAGIC We copy each shared table into a managed Delta table and add:
# MAGIC - `_source` — origin reference
# MAGIC - `_ingested_at` — ingestion timestamp

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ════════════════════════════════════════════
# MAGIC -- Bronze: Customers
# MAGIC -- ════════════════════════════════════════════
# MAGIC CREATE OR REPLACE TABLE main.bronze.customers
# MAGIC USING DELTA
# MAGIC COMMENT 'Raw customer data from Delta Share v01'
# MAGIC AS
# MAGIC SELECT
# MAGIC   *,
# MAGIC   'delta_share.v01.customers' AS _source,
# MAGIC   current_timestamp()          AS _ingested_at
# MAGIC FROM databricks_simulated_retail_customer_data.v01.customers;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ════════════════════════════════════════════
# MAGIC -- Bronze: Sales
# MAGIC -- ════════════════════════════════════════════
# MAGIC CREATE OR REPLACE TABLE main.bronze.sales
# MAGIC USING DELTA
# MAGIC COMMENT 'Raw sales/orders data from Delta Share v01'
# MAGIC AS
# MAGIC SELECT
# MAGIC   *,
# MAGIC   'delta_share.v01.sales' AS _source,
# MAGIC   current_timestamp()     AS _ingested_at
# MAGIC FROM databricks_simulated_retail_customer_data.v01.sales;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ════════════════════════════════════════════
# MAGIC -- Bronze: Sales Orders
# MAGIC -- ════════════════════════════════════════════
# MAGIC CREATE OR REPLACE TABLE main.bronze.sales_orders
# MAGIC USING DELTA
# MAGIC COMMENT 'Raw sales order line-item data from Delta Share v01'
# MAGIC AS
# MAGIC SELECT
# MAGIC   *,
# MAGIC   'delta_share.v01.sales_orders' AS _source,
# MAGIC   current_timestamp()            AS _ingested_at
# MAGIC FROM databricks_simulated_retail_customer_data.v01.sales_orders;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verify row counts in bronze
# MAGIC SELECT 'bronze.customers' AS table_name, COUNT(*) AS row_count FROM main.bronze.customers
# MAGIC UNION ALL
# MAGIC SELECT 'bronze.sales', COUNT(*) FROM main.bronze.sales
# MAGIC UNION ALL
# MAGIC SELECT 'bronze.sales_orders', COUNT(*) FROM main.bronze.sales_orders;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1.4 — Data Profiling
# MAGIC
# MAGIC Analyze nulls, duplicates, date ranges, and distinct counts on key columns.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ════════════════════════════════════════════
# MAGIC -- Profile: Customers
# MAGIC -- ════════════════════════════════════════════
# MAGIC SELECT
# MAGIC   COUNT(*)                                            AS total_rows,
# MAGIC   COUNT(DISTINCT customer_id)                         AS distinct_customer_ids,
# MAGIC   COUNT(*) - COUNT(DISTINCT customer_id)              AS duplicate_customer_ids,
# MAGIC   SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END)   AS null_customer_id,
# MAGIC   SUM(CASE WHEN customer_name IS NULL THEN 1 ELSE 0 END) AS null_customer_name,
# MAGIC   SUM(CASE WHEN state IS NULL THEN 1 ELSE 0 END)         AS null_state,
# MAGIC   SUM(CASE WHEN city IS NULL THEN 1 ELSE 0 END)          AS null_city,
# MAGIC   SUM(CASE WHEN loyalty_segment IS NULL THEN 1 ELSE 0 END) AS null_loyalty_segment,
# MAGIC   COUNT(DISTINCT state)                               AS distinct_states,
# MAGIC   COUNT(DISTINCT loyalty_segment)                     AS distinct_loyalty_segments,
# MAGIC   MIN(valid_from)                                     AS min_valid_from,
# MAGIC   MAX(valid_from)                                     AS max_valid_from
# MAGIC FROM main.bronze.customers;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ════════════════════════════════════════════
# MAGIC -- Profile: Sales Orders
# MAGIC -- ════════════════════════════════════════════
# MAGIC SELECT
# MAGIC   COUNT(*)                                             AS total_rows,
# MAGIC   COUNT(DISTINCT order_number)                         AS distinct_orders,
# MAGIC   COUNT(*) - COUNT(DISTINCT order_number)              AS duplicate_orders,
# MAGIC   SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END)    AS null_customer_id,
# MAGIC   SUM(CASE WHEN order_number IS NULL THEN 1 ELSE 0 END)   AS null_order_number,
# MAGIC   SUM(CASE WHEN ordered_products IS NULL THEN 1 ELSE 0 END) AS null_ordered_products,
# MAGIC   SUM(CASE WHEN order_datetime IS NULL THEN 1 ELSE 0 END) AS null_order_datetime,
# MAGIC   COUNT(DISTINCT customer_id)                          AS distinct_customers,
# MAGIC   MIN(order_datetime)                                  AS min_order_datetime,
# MAGIC   MAX(order_datetime)                                  AS max_order_datetime
# MAGIC FROM main.bronze.sales_orders;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ════════════════════════════════════════════
# MAGIC -- Profile: Sales
# MAGIC -- ════════════════════════════════════════════
# MAGIC SELECT
# MAGIC   COUNT(*)                                              AS total_rows,
# MAGIC   COUNT(DISTINCT customer_id)                           AS distinct_customers,
# MAGIC   SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END)     AS null_customer_id,
# MAGIC   SUM(CASE WHEN product_name IS NULL THEN 1 ELSE 0 END)    AS null_product_name,
# MAGIC   SUM(CASE WHEN order_date IS NULL THEN 1 ELSE 0 END)      AS null_order_date,
# MAGIC   SUM(CASE WHEN total_price IS NULL THEN 1 ELSE 0 END)     AS null_total_price,
# MAGIC   COUNT(DISTINCT product_category)                      AS distinct_categories,
# MAGIC   MIN(order_date)                                       AS min_order_date,
# MAGIC   MAX(order_date)                                       AS max_order_date,
# MAGIC   MIN(total_price)                                      AS min_total_price,
# MAGIC   MAX(total_price)                                      AS max_total_price,
# MAGIC   AVG(total_price)                                      AS avg_total_price
# MAGIC FROM main.bronze.sales;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM main.bronze.sales LIMIT 20;
# MAGIC SELECT * FROM main.bronze.sales_orders LIMIT 20;

# COMMAND ----------

# MAGIC %md
# MAGIC ## ✅ Task 1 Complete
# MAGIC
# MAGIC **Output tables:**
# MAGIC - `main.bronze.customers`
# MAGIC - `main.bronze.sales`
# MAGIC - `main.bronze.sales_orders`
# MAGIC
# MAGIC All tables landed as managed Delta tables with `_source` and `_ingested_at` metadata columns.
