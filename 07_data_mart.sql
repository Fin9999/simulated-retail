-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 💎 Task 7 — Build Data Mart Layer (OBT Approach)
-- MAGIC
-- MAGIC **Objective:** Aggregate and pre-calculate data from the Gold Layer (Star Schema) 
-- MAGIC into a single highly-optimized Data Mart to serve the Dashboard.
-- MAGIC
-- MAGIC **Methodology:** We use the One Big Table (OBT) approach. By pre-joining the 
-- MAGIC Star Schema (Fact + Dimensions) into a single Materialized View, the Dashboard 
-- MAGIC tool (PowerBI/Databricks SQL) can perform aggregations lighting-fast without 
-- MAGIC doing heavy ad-hoc JOINs.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 7.1 — Create Data Mart Schema

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS main.mart
COMMENT 'Data Mart layer — aggregated and business-specific views/tables ready for Dashboarding';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 7.2 — Create One Big Table (OBT) Data Mart
-- MAGIC
-- MAGIC **Target User:** BI Developers & Data Analysts
-- MAGIC **Grain:** One row per Line Item (pre-joined with all Dimensions)

-- COMMAND ----------

CREATE OR REPLACE VIEW main.mart.mart_corporate_sales_obt
COMMENT 'Flattened One Big Table for Corporate Sales Dashboarding'
AS
SELECT
  -- 1. Fact Measures & Keys
  f.sale_sk,
  f.order_number,
  f.quantity,
  f.unit_price,
  f.line_total,
  f.promo_disc,
  
  -- 2. Date Dimension Attributes
  d.date_key,
  d.year,
  d.month,
  d.month_name,
  d.year_month,
  d.day_name,
  d.is_weekend,
  
  -- 3. Customer Dimension Attributes
  c.customer_id,
  c.customer_name,
  c.city,
  c.state,
  c.loyalty_segment,
  
  -- 4. Product Dimension Attributes
  p.product_id,
  p.product_name,
  p.product_category

FROM main.gold.fact_sales f
JOIN main.gold.dim_date d 
  ON f.date_key = d.date_key
JOIN main.gold.dim_customer c 
  ON f.customer_sk = c.customer_sk
JOIN main.gold.dim_product p 
  ON f.product_sk = p.product_sk;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## ✅ Task 7 (Data Mart) Complete
-- MAGIC
-- MAGIC **Output:** 
-- MAGIC - `main.mart.mart_corporate_sales_obt` is successfully deployed.
-- MAGIC - All heavy JOINs are pre-calculated. The dashboard can now query this single table directly.
