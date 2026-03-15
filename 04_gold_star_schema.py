# Databricks notebook source
# MAGIC %md
# MAGIC # 🥇 Task 4 — Build Gold Layer (Star Schema)
# MAGIC
# MAGIC **Objective:** Build a proper star schema from the silver layer with:
# MAGIC - `fact_sales` — grain: line item, contains FK + measures
# MAGIC - `dim_customer` — SCD Type 2 (valid_from, valid_to, is_current)
# MAGIC - `dim_product` — product attributes
# MAGIC - `dim_date` — calendar dimension
# MAGIC
# MAGIC **Source tables:**
# MAGIC - `main.silver.transactions` — flat denormalized table
# MAGIC - `main.silver.customers_cleaned` — customer master data

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4.1 — Create Gold Schema

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS main.gold
# MAGIC COMMENT 'Gold layer — star schema with fact and dimension tables';

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4.2 — Dimension: Date (`dim_date`)
# MAGIC
# MAGIC A calendar dimension covering the full range of order dates in the data.
# MAGIC Breakdown: day, month, quarter, year + helper columns.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE main.gold.dim_date
# MAGIC USING DELTA
# MAGIC COMMENT 'Date dimension — calendar breakdown'
# MAGIC AS
# MAGIC WITH date_range AS (
# MAGIC   SELECT EXPLODE(SEQUENCE(
# MAGIC     (SELECT COALESCE(MIN(CAST(order_date AS DATE)), DATE '2019-01-01') FROM main.silver.transactions),
# MAGIC     (SELECT COALESCE(MAX(CAST(order_date AS DATE)), DATE '2025-12-31') FROM main.silver.transactions),
# MAGIC     INTERVAL 1 DAY
# MAGIC   )) AS date_key
# MAGIC )
# MAGIC SELECT
# MAGIC   date_key,
# MAGIC   YEAR(date_key)                                     AS year,
# MAGIC   QUARTER(date_key)                                  AS quarter,
# MAGIC   MONTH(date_key)                                    AS month,
# MAGIC   DAY(date_key)                                      AS day,
# MAGIC   DAYOFWEEK(date_key)                                AS day_of_week,
# MAGIC   DATE_FORMAT(date_key, 'EEEE')                      AS day_name,
# MAGIC   DATE_FORMAT(date_key, 'MMMM')                      AS month_name,
# MAGIC   WEEKOFYEAR(date_key)                               AS week_of_year,
# MAGIC   CASE WHEN DAYOFWEEK(date_key) IN (1, 7) THEN TRUE ELSE FALSE END AS is_weekend,
# MAGIC   CONCAT(YEAR(date_key), '-Q', QUARTER(date_key))    AS year_quarter,
# MAGIC   DATE_FORMAT(date_key, 'yyyy-MM')                   AS year_month
# MAGIC FROM date_range;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verify dim_date
# MAGIC SELECT COUNT(*) AS total_dates, MIN(date_key) AS min_date, MAX(date_key) AS max_date
# MAGIC FROM main.gold.dim_date;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM main.gold.dim_date LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4.3 — Dimension: Product (`dim_product`)
# MAGIC
# MAGIC Unique products dari transactions table, dedup by `product_id`.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE main.gold.dim_product
# MAGIC USING DELTA
# MAGIC COMMENT 'Product dimension — unique product attributes'
# MAGIC AS
# MAGIC WITH product_sources AS (
# MAGIC   SELECT DISTINCT
# MAGIC     product_id,
# MAGIC     product_name,
# MAGIC     product_category,
# MAGIC     currency,
# MAGIC     unit_of_measure
# MAGIC   FROM main.silver.transactions
# MAGIC   WHERE product_id IS NOT NULL
# MAGIC ),
# MAGIC ranked AS (
# MAGIC   SELECT
# MAGIC     *,
# MAGIC     ROW_NUMBER() OVER (PARTITION BY product_id ORDER BY product_name) AS _rn
# MAGIC   FROM product_sources
# MAGIC )
# MAGIC SELECT
# MAGIC   -- Surrogate key
# MAGIC   ROW_NUMBER() OVER (ORDER BY product_id) AS product_sk,
# MAGIC   product_id,
# MAGIC   product_name,
# MAGIC   product_category,
# MAGIC   currency,
# MAGIC   unit_of_measure,
# MAGIC   current_timestamp() AS _loaded_at
# MAGIC FROM ranked
# MAGIC WHERE _rn = 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verify dim_product
# MAGIC SELECT COUNT(*) AS total_products FROM main.gold.dim_product;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM main.gold.dim_product LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4.4 — Dimension: Customer (`dim_customer`) — SCD Type 2
# MAGIC
# MAGIC Source: `main.silver.customers_cleaned`
# MAGIC
# MAGIC SCD Type 2 columns:
# MAGIC - `valid_from` — kapan record ini berlaku
# MAGIC - `valid_to` — kapan record ini expire (NULL = masih aktif)
# MAGIC - `is_current` — TRUE jika ini record terbaru
# MAGIC
# MAGIC Setiap customer bisa punya **multiple rows** (history of changes).

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE main.gold.dim_customer
# MAGIC USING DELTA
# MAGIC COMMENT 'Customer dimension — SCD Type 2 with valid_from/valid_to/is_current'
# MAGIC AS
# MAGIC SELECT
# MAGIC   -- Surrogate key (unique per version of customer)
# MAGIC   ROW_NUMBER() OVER (ORDER BY customer_id, valid_from_ISO) AS customer_sk,
# MAGIC   -- Natural key
# MAGIC   customer_id,
# MAGIC   -- Customer attributes
# MAGIC   customer_name_raw                                    AS customer_name,
# MAGIC   state,
# MAGIC   city,
# MAGIC   postcode,
# MAGIC   street,
# MAGIC   number                                               AS street_number,
# MAGIC   region,
# MAGIC   district,
# MAGIC   lon                                                  AS longitude,
# MAGIC   lat                                                  AS latitude,
# MAGIC   ship_to_address,
# MAGIC   units_purchased,
# MAGIC   loyalty_segment,
# MAGIC   -- SCD Type 2 columns
# MAGIC   COALESCE(valid_from_ISO, current_timestamp())        AS valid_from,
# MAGIC   valid_to_ISO                                         AS valid_to,
# MAGIC   CASE WHEN valid_to_ISO IS NULL THEN TRUE ELSE FALSE END AS is_current,
# MAGIC   -- Metadata
# MAGIC   current_timestamp()                                  AS _loaded_at
# MAGIC FROM main.silver.customers_cleaned;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verify dim_customer: total vs current vs historical
# MAGIC SELECT
# MAGIC   COUNT(*)                                         AS total_rows,
# MAGIC   SUM(CASE WHEN is_current THEN 1 ELSE 0 END)     AS current_records,
# MAGIC   SUM(CASE WHEN NOT is_current THEN 1 ELSE 0 END) AS historical_records
# MAGIC FROM main.gold.dim_customer;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Sample: customer dengan multiple versions (SCD2 in action)
# MAGIC SELECT customer_sk, customer_id, customer_name, city, state,
# MAGIC        valid_from, valid_to, is_current
# MAGIC FROM main.gold.dim_customer
# MAGIC WHERE customer_id IN (
# MAGIC   SELECT customer_id FROM main.gold.dim_customer
# MAGIC   GROUP BY customer_id HAVING COUNT(*) > 1
# MAGIC )
# MAGIC ORDER BY customer_id, valid_from
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4.5 — Fact: Sales (`fact_sales`)
# MAGIC
# MAGIC Grain: **one row per line item**, with foreign keys referencing dimensions
# MAGIC and numeric measures (quantity, unit_price, line_total).
# MAGIC
# MAGIC JOIN ke `dim_customer` menggunakan `is_current = TRUE`
# MAGIC (fact hanya reference customer version terbaru).

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE main.gold.fact_sales
# MAGIC USING DELTA
# MAGIC COMMENT 'Fact table — line-item grain with FK to dimensions and measures'
# MAGIC AS
# MAGIC SELECT
# MAGIC   -- Surrogate key for the fact row
# MAGIC   ROW_NUMBER() OVER (ORDER BY t.order_date, t.order_number, t.product_id) AS sale_sk,
# MAGIC   -- Foreign keys to dimensions
# MAGIC   dc.customer_sk,
# MAGIC   dp.product_sk,
# MAGIC   CAST(t.order_date AS DATE)          AS date_key,
# MAGIC   -- Degenerate dimension (kept in fact, no separate dim table)
# MAGIC   t.order_number,
# MAGIC   -- Measures
# MAGIC   t.quantity,
# MAGIC   t.unit_price,
# MAGIC   t.line_total,
# MAGIC   -- Promo measures
# MAGIC   t.promo_disc,
# MAGIC   t.promo_id,
# MAGIC   -- Order status (from CDC Task 3)
# MAGIC   t.order_status,
# MAGIC   -- Metadata
# MAGIC   -- t._record_source,
# MAGIC   current_timestamp()                 AS _loaded_at
# MAGIC FROM main.silver.transactions t
# MAGIC LEFT JOIN main.gold.dim_customer dc
# MAGIC   ON t.customer_id = dc.customer_id
# MAGIC   AND dc.is_current = TRUE
# MAGIC LEFT JOIN main.gold.dim_product dp
# MAGIC   ON t.product_id = dp.product_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verify fact_sales
# MAGIC SELECT
# MAGIC   COUNT(*)                       AS total_rows,
# MAGIC   COUNT(DISTINCT customer_sk)    AS distinct_customers,
# MAGIC   COUNT(DISTINCT product_sk)     AS distinct_products,
# MAGIC   COUNT(DISTINCT date_key)       AS distinct_dates,
# MAGIC   SUM(line_total)                AS total_revenue,
# MAGIC   SUM(quantity)                  AS total_quantity,
# MAGIC   ROUND(AVG(unit_price), 2)      AS avg_unit_price
# MAGIC FROM main.gold.fact_sales;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM main.gold.fact_sales LIMIT 1000;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- FK integrity check: any fact rows without matching dimension?
# MAGIC SELECT
# MAGIC   SUM(CASE WHEN customer_sk IS NULL THEN 1 ELSE 0 END) AS missing_customer_fk,
# MAGIC   SUM(CASE WHEN product_sk IS NULL THEN 1 ELSE 0 END)  AS missing_product_fk,
# MAGIC   SUM(CASE WHEN date_key IS NULL THEN 1 ELSE 0 END)    AS missing_date_fk
# MAGIC FROM main.gold.fact_sales;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4.6 — Star Schema Validation: End-to-End JOIN

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Test: join fact → all dimensions
# MAGIC SELECT
# MAGIC   dd.year,
# MAGIC   dd.month_name,
# MAGIC   dc.state,
# MAGIC   dp.product_name,
# MAGIC   SUM(f.line_total) AS revenue,
# MAGIC   SUM(f.quantity)   AS units_sold
# MAGIC FROM main.gold.fact_sales f
# MAGIC JOIN main.gold.dim_date dd     ON f.date_key = dd.date_key
# MAGIC JOIN main.gold.dim_customer dc ON f.customer_sk = dc.customer_sk
# MAGIC JOIN main.gold.dim_product dp  ON f.product_sk = dp.product_sk
# MAGIC GROUP BY dd.year, dd.month_name, dc.state, dp.product_name
# MAGIC ORDER BY revenue DESC
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Revenue per quarter
# MAGIC SELECT
# MAGIC   dd.year_quarter,
# MAGIC   COUNT(DISTINCT f.sale_sk)  AS total_transactions,
# MAGIC   ROUND(SUM(f.line_total), 2) AS total_revenue,
# MAGIC   ROUND(AVG(f.line_total), 2) AS avg_line_total
# MAGIC FROM main.gold.fact_sales f
# MAGIC JOIN main.gold.dim_date dd ON f.date_key = dd.date_key
# MAGIC GROUP BY dd.year_quarter
# MAGIC ORDER BY dd.year_quarter;

# COMMAND ----------

# MAGIC %md
# MAGIC ## ✅ Task 4 Complete
# MAGIC
# MAGIC **Star Schema Output:**
# MAGIC
# MAGIC | Table | Description | Key Column |
# MAGIC |---|---|---|
# MAGIC | `main.gold.dim_date` | Calendar dimension | `date_key` |
# MAGIC | `main.gold.dim_product` | Product attributes + surrogate key | `product_sk` |
# MAGIC | `main.gold.dim_customer` | SCD Type 2 (valid_from, valid_to, is_current) | `customer_sk` |
# MAGIC | `main.gold.fact_sales` | Line-item grain with FK + measures | `sale_sk` |
# MAGIC
# MAGIC **Star Schema Diagram:**
# MAGIC ```
# MAGIC              dim_date
# MAGIC                 │
# MAGIC                 │ date_key
# MAGIC                 │
# MAGIC dim_customer ── fact_sales ── dim_product
# MAGIC   customer_sk     │           product_sk
# MAGIC                   │
# MAGIC              (measures:
# MAGIC              quantity,
# MAGIC              unit_price,
# MAGIC              line_total)
# MAGIC ```
