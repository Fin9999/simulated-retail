-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 🥈 Task 2 — Build Silver Layer
-- MAGIC
-- MAGIC **Objective:** Clean and standardize bronze tables, then join them into a unified
-- MAGIC denormalized `transactions` table (grain: one row per line item).

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2.1 — Create Silver Schema

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS main.silver
COMMENT 'Silver layer — cleaned, deduplicated, and standardized data'

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2.2 — Clean & Standardize: Customers

-- COMMAND ----------

CREATE OR REPLACE TABLE main.silver.customers_cleaned AS 
  SELECT DISTINCT
    CAST(customer_id AS STRING) AS customer_id,
    CAST(tax_id AS STRING) AS tax_id,
    CAST(tax_code AS STRING) AS tax_code,
    CAST(customer_name AS STRING) AS customer_name_raw,
    COALESCE(CAST(state AS STRING), 'UNKNOWN') AS state,
    COALESCE(INITCAP(TRIM(city)), 'UNKNOWN') AS city,
    CAST(postcode AS STRING) AS postcode,
    COALESCE(INITCAP(TRIM(street)), 'UNKNOWN') AS street,
    CAST(number AS STRING) AS number,
    COALESCE(INITCAP(TRIM(unit)), 'UNKNOWN') AS unit,
    COALESCE(TRIM(region), 'UNKNOWN') AS region,
    COALESCE(INITCAP(TRIM(region)),'UNKOWN') AS district,
    CAST(lon AS DOUBLE) AS lon,
    CAST(lat AS DOUBLE) AS lat,
    CAST(ship_to_address AS STRING) AS ship_to_address,
    CAST(FROM_UNIXTIME(valid_from) AS TIMESTAMP) AS valid_from_ISO,
    CAST(FROM_UNIXTIME(valid_to) AS TIMESTAMP) AS valid_to_ISO,
    CAST(units_purchased AS FLOAT) AS units_purchased,
    CAST(loyalty_segment AS STRING) AS loyalty_segment
  FROM main.bronze.customers;

SELECT * FROM main.silver.customers_cleaned LIMIT 10;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2.3 — Clean & Standardize: Sales (Explode Line Items)
-- MAGIC
-- MAGIC The `ordered_products` column is a JSON array. We explode it so each row
-- MAGIC represents **one line item** (product within an order).

-- COMMAND ----------

CREATE OR REPLACE TABLE main.silver.sales_cleaned AS
WITH parsed_sales AS (
  SELECT *,
  from_json(
    product,
    'STRUCT<
        curr: STRING,
        id: STRING,
        name: STRING,
        price: DOUBLE,
        qty: INT,
        unit: STRING
    >'
  ) AS product_json
  FROM main.bronze.sales
)

SELECT 
  CAST(customer_id AS STRING) AS customer_id,
  INITCAP(TRIM(customer_name)) AS customer_name,
  CAST(product_name AS STRING) AS product_name,
  CAST(order_date AS DATE) AS order_date,
  CAST(product_category AS STRING) AS product_category,
  product_json.curr AS currency,
  product_json.id AS product_id,
  product_json.name AS product_parsed_name,
  product_json.price AS price,
  product_json.qty AS qty,
  product_json.unit AS unit,
  CAST(total_price AS FLOAT) AS total_price
FROM parsed_sales;

SELECT * FROM main.silver.sales_cleaned LIMIT 10;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2.4 — Clean & Standardize: Sales Orders

-- COMMAND ----------

CREATE OR REPLACE TABLE main.silver.sales_orders_cleaned AS
WITH products_parsed AS (
  SELECT *,
  from_json(
    ordered_products,
    'ARRAY<STRUCT<
        curr: STRING,
        id: STRING,
        name: STRING,
        price: STRING,
        qty: STRING,
        unit: STRING,
        promotion_info: STRUCT<
          promo_disc: DOUBLE,
          promo_id: STRING,
          promo_item: STRING,
          promo_qty: STRING
        >
    >>'
  ) AS products_array
  FROM main.bronze.sales_orders
),

exploded_products AS (
  SELECT *,
  explode(products_array) AS product_items
  FROM products_parsed
)

SELECT
  CAST(customer_id AS STRING) AS customer_id,
  INITCAP(TRIM(customer_name)) AS customer_name,
  CAST(number_of_line_items AS INTEGER) AS number_of_line_items,
  CAST(FROM_UNIXTIME(CAST(order_datetime AS BIGINT)) AS DATE) AS order_date,
  CAST(order_number AS STRING) AS order_number,
  CAST(ordered_products AS STRING) AS ordered_products,
  CAST(promo_info AS STRING) AS promo_info,
  product_items.id AS product_id,
  INITCAP(product_items.name) AS product_name,
  CAST(product_items.price AS DOUBLE) AS price,
  CAST(product_items.qty AS INTEGER) AS quantity,
  product_items.curr AS currency,
  CAST(product_items.promotion_info.promo_disc AS DOUBLE) AS promo_disc,
  product_items.promotion_info.promo_id AS promo_id,
  product_items.promotion_info.promo_item AS promo_item,
  CAST(product_items.promotion_info.promo_qty AS INTEGER) AS promo_qty
FROM exploded_products;
SELECT * FROM main.silver.sales_orders_cleaned LIMIT 10;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2.5 — Build Unified Denormalized Transactions Table
-- MAGIC
-- MAGIC Join customers + sales + sales_orders into a single flat table.
-- MAGIC Grain: **one row per line item** (product within an order).

-- COMMAND ----------

CREATE OR REPLACE TABLE main.silver.transactions AS

-- Step 1: Gabungkan kedua sumber sales dengan kolom yang seragam
WITH all_line_items AS (
  -- Source 1: sales_cleaned (dari bronze.sales — 1 row per product)
  SELECT
    customer_id,
    customer_name,
    CAST(NULL AS STRING)                 AS order_number,
    CAST(order_date AS DATE)        AS order_date,
    product_id,
    product_name,
    product_category,
    currency,
    price                                AS unit_price,
    qty                                  AS quantity,
    unit                                 AS unit_of_measure,
    total_price                          AS line_total,
    CAST(NULL AS DOUBLE)                 AS promo_disc,
    CAST(NULL AS STRING)                 AS promo_id,
    'sales'                              AS _record_source
  FROM main.silver.sales_cleaned

  UNION ALL

  -- Source 2: sales_orders_cleaned (dari bronze.sales_orders — exploded line items)
  SELECT
    customer_id,
    customer_name,
    order_number,
    CAST(order_date AS DATE)         AS order_date,
    product_id,
    product_name,
    CAST(NULL AS STRING)                 AS product_category,
    currency,
    price                                AS unit_price,
    quantity,
    CAST(NULL AS STRING)                 AS unit_of_measure,
    price * quantity                     AS line_total,
    promo_disc,
    promo_id,
    'sales_orders'                       AS _record_source
  FROM main.silver.sales_orders_cleaned
)

-- Step 2: JOIN dengan customers untuk memperkaya data transaksi
SELECT
  -- Customer fields
  li.customer_id,
  c.customer_name_raw AS customer_name,
  c.state,
  c.city,
  c.region,
  c.loyalty_segment,
  -- Order fields
  li.order_number,
  li.order_date,
  -- Product fields
  li.product_id,
  li.product_name,
  li.product_category,
  li.currency,
  li.unit_price,
  li.quantity,
  li.unit_of_measure,
  li.line_total,
  -- Promo fields
  li.promo_disc,
  li.promo_id,
  CAST(NULL AS STRING) AS order_status,
  CAST(NULL AS TIMESTAMP) AS status_timestamp,
  current_timestamp() AS _created_at
FROM all_line_items li
LEFT JOIN main.silver.customers_cleaned c
  ON li.customer_id = c.customer_id;

SELECT * FROM main.silver.transactions;

-- COMMAND ----------

SELECT COUNT(*) AS jumlah_baris FROM main.silver.sales_cleaned;


-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## ✅ Task 2 Complete
-- MAGIC
-- MAGIC **Output tables:**
-- MAGIC - `main.silver.customers` — cleaned, deduplicated customers
-- MAGIC - `main.silver.sales_line_items` — exploded product-level line items from sales
-- MAGIC - `main.silver.sales_orders` — cleaned sales orders with parsed JSON
-- MAGIC - `main.silver.transactions` — unified denormalized flat table (one row per line item)
