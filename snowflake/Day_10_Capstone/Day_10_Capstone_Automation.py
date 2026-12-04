# Databricks notebook source
# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO workspace.silver.capstone_orders_clean AS t
# MAGIC
# MAGIC USING workspace.silver.orders_incremental_clean AS s
# MAGIC
# MAGIC ON t.order_id = s.order_id
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC     AND s.updated_ts > t.updated_ts
# MAGIC THEN UPDATE SET *
# MAGIC
# MAGIC WHEN NOT MATCHED
# MAGIC THEN INSERT *;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE TABLE workspace.gold.capstone_store_sales
# MAGIC USING DELTA AS
# MAGIC
# MAGIC SELECT
# MAGIC     CAST(order_ts AS DATE) AS sales_date,
# MAGIC     store_id,
# MAGIC     store_name,
# MAGIC     region,
# MAGIC     COUNT(DISTINCT order_id) AS total_orders,
# MAGIC     SUM(quantity) AS total_units,
# MAGIC     SUM(revenue) AS total_revenue
# MAGIC
# MAGIC FROM workspace.silver.orders_capstone_enriched
# MAGIC
# MAGIC GROUP BY
# MAGIC     CAST(order_ts AS DATE),
# MAGIC     store_id,
# MAGIC     store_name,
# MAGIC     region;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE TABLE workspace.gold.capstone_category_sales
# MAGIC USING DELTA AS
# MAGIC
# MAGIC SELECT
# MAGIC     CAST(order_ts AS DATE) AS sales_date,
# MAGIC     category,
# MAGIC     COUNT(DISTINCT order_id) AS total_orders,
# MAGIC     SUM(quantity) AS total_units,
# MAGIC     SUM(revenue) AS total_revenue
# MAGIC
# MAGIC FROM workspace.silver.orders_capstone_enriched
# MAGIC
# MAGIC GROUP BY
# MAGIC     CAST(order_ts AS DATE),
# MAGIC     category;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE TABLE workspace.gold.capstone_segment_sales
# MAGIC USING DELTA AS
# MAGIC
# MAGIC SELECT
# MAGIC     segment,
# MAGIC     COUNT(DISTINCT customer_id) AS total_customers,
# MAGIC     COUNT(DISTINCT order_id) AS total_orders,
# MAGIC     SUM(quantity) AS total_units,
# MAGIC     SUM(revenue) AS total_revenue,
# MAGIC     ROUND(
# MAGIC         SUM(revenue) / COUNT(DISTINCT order_id),
# MAGIC         2
# MAGIC     ) AS avg_order_value
# MAGIC
# MAGIC FROM workspace.silver.orders_capstone_enriched
# MAGIC
# MAGIC GROUP BY segment;