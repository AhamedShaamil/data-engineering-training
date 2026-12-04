# Databricks notebook source
# MAGIC %md
# MAGIC # Day 10 – Capstone Project: Databricks
# MAGIC
# MAGIC ## Objective
# MAGIC
# MAGIC Validate and complete the retail data engineering
# MAGIC pipeline developed during Week 1.
# MAGIC
# MAGIC ## Step 1 – Existing Pipeline Inspection
# MAGIC
# MAGIC Identify existing Bronze, Silver and Gold tables
# MAGIC and determine missing capstone requirements.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Retrieve existing tables and views
# MAGIC -- from our training environment
# MAGIC
# MAGIC SELECT
# MAGIC     table_schema,
# MAGIC     table_name,
# MAGIC     table_type
# MAGIC FROM workspace.information_schema.tables
# MAGIC WHERE table_schema IN (
# MAGIC     'bronze',
# MAGIC     'silver',
# MAGIC     'gold',
# MAGIC     'default'
# MAGIC )
# MAGIC ORDER BY table_schema, table_name;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 – Capstone Gap Analysis
# MAGIC
# MAGIC Inspect existing Silver and Gold table structures.
# MAGIC
# MAGIC Identify missing reference attributes and business
# MAGIC reporting requirements before implementing changes.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Inspect existing Silver and Gold table columns
# MAGIC
# MAGIC SELECT
# MAGIC     table_schema,
# MAGIC     table_name,
# MAGIC     column_name,
# MAGIC     data_type
# MAGIC FROM workspace.information_schema.columns
# MAGIC
# MAGIC WHERE
# MAGIC     table_schema = 'gold'
# MAGIC
# MAGIC     OR (
# MAGIC         table_schema = 'silver'
# MAGIC         AND table_name IN (
# MAGIC             'orders_clean',
# MAGIC             'orders_enriched',
# MAGIC             'customers_reference',
# MAGIC             'products_reference'
# MAGIC         )
# MAGIC     )
# MAGIC
# MAGIC ORDER BY
# MAGIC     table_schema,
# MAGIC     table_name,
# MAGIC     ordinal_position;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 – Complete Missing Reference Data
# MAGIC
# MAGIC Inspect the original source files and identify
# MAGIC the reference data required for store and region
# MAGIC level business reporting.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Inspect original source files
# MAGIC LIST '/Volumes/workspace/default/day1_data/';

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 – Store Reference Ingestion and Transformation
# MAGIC
# MAGIC Load the stores CSV file into the Bronze layer
# MAGIC and prepare validated store reference data in
# MAGIC the Silver layer for regional sales reporting.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Load original store records into the Bronze layer
# MAGIC
# MAGIC CREATE OR REPLACE TABLE workspace.bronze.stores
# MAGIC USING DELTA
# MAGIC AS
# MAGIC SELECT
# MAGIC     store_id,
# MAGIC     store_name,
# MAGIC     region
# MAGIC FROM read_files(
# MAGIC     '/Volumes/workspace/default/day1_data/stores.csv',
# MAGIC     format => 'csv',
# MAGIC     header => true,
# MAGIC     schema => 'store_id STRING, store_name STRING, region STRING',
# MAGIC     mode => 'FAILFAST'
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Verify the ingested store reference data
# MAGIC
# MAGIC SELECT *
# MAGIC FROM workspace.bronze.stores;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5 – Silver Store Reference Transformation
# MAGIC
# MAGIC Standardize store identifiers, remove missing
# MAGIC values and duplicate records, and ensure unique
# MAGIC store IDs for reliable order enrichment.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Create clean and unique store reference data
# MAGIC
# MAGIC CREATE OR REPLACE TABLE workspace.silver.stores_reference
# MAGIC USING DELTA
# MAGIC AS
# MAGIC
# MAGIC WITH cleaned AS (
# MAGIC
# MAGIC     -- Standardize values and remove exact duplicates
# MAGIC
# MAGIC     SELECT DISTINCT
# MAGIC         UPPER(TRIM(store_id)) AS store_id,
# MAGIC         TRIM(store_name) AS store_name,
# MAGIC         TRIM(region) AS region
# MAGIC
# MAGIC     FROM workspace.bronze.stores
# MAGIC
# MAGIC     -- Exclude missing and empty values
# MAGIC
# MAGIC     WHERE NULLIF(TRIM(store_id), '') IS NOT NULL
# MAGIC       AND NULLIF(TRIM(store_name), '') IS NOT NULL
# MAGIC       AND NULLIF(TRIM(region), '') IS NOT NULL
# MAGIC )
# MAGIC
# MAGIC -- Ensure one reliable record per store ID
# MAGIC
# MAGIC SELECT
# MAGIC     store_id,
# MAGIC     MAX(store_name) AS store_name,
# MAGIC     MAX(region) AS region
# MAGIC
# MAGIC FROM cleaned
# MAGIC
# MAGIC GROUP BY store_id
# MAGIC
# MAGIC HAVING COUNT(*) = 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Validate completeness and uniqueness
# MAGIC
# MAGIC SELECT
# MAGIC     (
# MAGIC         SELECT COUNT(*)
# MAGIC         FROM workspace.bronze.stores
# MAGIC     ) AS bronze_records,
# MAGIC
# MAGIC     COUNT(*) AS silver_records,
# MAGIC
# MAGIC     COUNT(DISTINCT store_id) AS unique_store_ids,
# MAGIC
# MAGIC     COUNT(DISTINCT region) AS total_regions,
# MAGIC
# MAGIC     COUNT(*) - COUNT(DISTINCT store_id)
# MAGIC         AS duplicate_store_ids
# MAGIC
# MAGIC FROM workspace.silver.stores_reference;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6 – Complete Silver Order Enrichment
# MAGIC
# MAGIC Extend the existing enriched orders view with
# MAGIC store reference information using a LEFT JOIN.
# MAGIC
# MAGIC Preserve accepted order transactions, identify
# MAGIC unmatched stores and ensure revenue consistency.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Extend existing orders with store information
# MAGIC
# MAGIC CREATE OR REPLACE VIEW
# MAGIC workspace.silver.orders_capstone_enriched AS
# MAGIC
# MAGIC SELECT
# MAGIC     o.*,
# MAGIC
# MAGIC     s.store_name,
# MAGIC     s.region,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN s.store_id IS NOT NULL THEN TRUE
# MAGIC         ELSE FALSE
# MAGIC     END AS store_matched
# MAGIC
# MAGIC FROM workspace.silver.orders_enriched AS o
# MAGIC
# MAGIC LEFT JOIN workspace.silver.stores_reference AS s
# MAGIC
# MAGIC     ON UPPER(TRIM(o.store_id)) = s.store_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Compare order counts and revenue across Silver layers
# MAGIC
# MAGIC SELECT
# MAGIC     'Before enrichment' AS stage,
# MAGIC     COUNT(*) AS total_rows,
# MAGIC     COUNT(DISTINCT order_id) AS unique_orders,
# MAGIC     SUM(quantity * unit_price) AS total_revenue
# MAGIC
# MAGIC FROM workspace.silver.orders_clean
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'After existing enrichment',
# MAGIC     COUNT(*),
# MAGIC     COUNT(DISTINCT order_id),
# MAGIC     SUM(revenue)
# MAGIC
# MAGIC FROM workspace.silver.orders_enriched
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'After capstone enrichment',
# MAGIC     COUNT(*),
# MAGIC     COUNT(DISTINCT order_id),
# MAGIC     SUM(revenue)
# MAGIC
# MAGIC FROM workspace.silver.orders_capstone_enriched;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Identify reference data quality issues
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_orders,
# MAGIC
# MAGIC     COUNT_IF(store_matched = FALSE)
# MAGIC         AS unmatched_stores,
# MAGIC
# MAGIC     COUNT_IF(product_matched IS NOT TRUE)
# MAGIC         AS unmatched_products,
# MAGIC
# MAGIC     COUNT_IF(customer_verified IS NOT TRUE)
# MAGIC         AS unverified_customers,
# MAGIC
# MAGIC     COUNT_IF(NULLIF(TRIM(segment), '') IS NULL)
# MAGIC         AS missing_customer_segments
# MAGIC
# MAGIC FROM workspace.silver.orders_capstone_enriched;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7 – Capstone Gold Business Reports
# MAGIC
# MAGIC Generate business-ready sales reports from the
# MAGIC enriched Silver orders dataset.
# MAGIC
# MAGIC Business outputs:
# MAGIC - Daily sales by store and region
# MAGIC - Daily sales by product category
# MAGIC - Revenue and average order value by customer segment

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Generate daily store and region sales
# MAGIC
# MAGIC CREATE OR REPLACE TABLE workspace.gold.capstone_store_sales
# MAGIC USING DELTA
# MAGIC AS
# MAGIC
# MAGIC SELECT
# MAGIC     CAST(order_ts AS DATE) AS sales_date,
# MAGIC     store_id,
# MAGIC     store_name,
# MAGIC     region,
# MAGIC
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
# MAGIC -- Generate daily product category sales
# MAGIC
# MAGIC CREATE OR REPLACE TABLE workspace.gold.capstone_category_sales
# MAGIC USING DELTA
# MAGIC AS
# MAGIC
# MAGIC SELECT
# MAGIC     CAST(order_ts AS DATE) AS sales_date,
# MAGIC     category,
# MAGIC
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
# MAGIC -- Generate customer segment business metrics
# MAGIC
# MAGIC CREATE OR REPLACE TABLE workspace.gold.capstone_segment_sales
# MAGIC USING DELTA
# MAGIC AS
# MAGIC
# MAGIC SELECT
# MAGIC     segment,
# MAGIC
# MAGIC     COUNT(DISTINCT customer_id) AS total_customers,
# MAGIC     COUNT(DISTINCT order_id) AS total_orders,
# MAGIC     SUM(quantity) AS total_units,
# MAGIC     SUM(revenue) AS total_revenue,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(revenue) / COUNT(DISTINCT order_id),
# MAGIC         2
# MAGIC     ) AS avg_order_value
# MAGIC
# MAGIC FROM workspace.silver.orders_capstone_enriched
# MAGIC
# MAGIC GROUP BY segment;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Reconcile revenue across Silver and Gold outputs
# MAGIC
# MAGIC SELECT
# MAGIC     'Silver Enriched' AS report,
# MAGIC     SUM(revenue) AS total_revenue
# MAGIC FROM workspace.silver.orders_capstone_enriched
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Gold Store Sales',
# MAGIC     SUM(total_revenue)
# MAGIC FROM workspace.gold.capstone_store_sales
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Gold Category Sales',
# MAGIC     SUM(total_revenue)
# MAGIC FROM workspace.gold.capstone_category_sales
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Gold Segment Sales',
# MAGIC     SUM(total_revenue)
# MAGIC FROM workspace.gold.capstone_segment_sales;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 8 – Semi-Structured Data Processing
# MAGIC
# MAGIC Inspect and ingest JSON order events into Bronze.
# MAGIC
# MAGIC Transform nested JSON structures into relational
# MAGIC rows for downstream analysis.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Inspect the original JSON content
# MAGIC
# MAGIC SELECT
# MAGIC     SUBSTRING(value, 1, 2000) AS json_preview
# MAGIC
# MAGIC FROM read_files(
# MAGIC     '/Volumes/workspace/default/day1_data/order_events.json',
# MAGIC     format => 'text',
# MAGIC     wholeText => true
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Ingest nested JSON events into Bronze
# MAGIC
# MAGIC CREATE OR REPLACE TABLE workspace.bronze.order_events
# MAGIC USING DELTA
# MAGIC AS
# MAGIC
# MAGIC SELECT
# MAGIC     order_id,
# MAGIC     status,
# MAGIC     event_ts,
# MAGIC     line_items
# MAGIC
# MAGIC FROM read_files(
# MAGIC     '/Volumes/workspace/default/day1_data/order_events.json',
# MAGIC     format => 'json',
# MAGIC     multiLine => false,
# MAGIC     schema => 'order_id STRING,
# MAGIC                status STRING,
# MAGIC                event_ts TIMESTAMP,
# MAGIC                line_items ARRAY<STRUCT<
# MAGIC                    product_id: STRING,
# MAGIC                    quantity: INT
# MAGIC                >>',
# MAGIC     mode => 'FAILFAST'
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Flatten nested order event line items
# MAGIC
# MAGIC CREATE OR REPLACE TABLE
# MAGIC workspace.silver.order_events_flattened
# MAGIC USING DELTA
# MAGIC AS
# MAGIC
# MAGIC SELECT
# MAGIC     e.order_id,
# MAGIC     e.status,
# MAGIC     e.event_ts,
# MAGIC
# MAGIC     item.product_id AS product_id,
# MAGIC     item.quantity AS quantity
# MAGIC
# MAGIC FROM workspace.bronze.order_events AS e,
# MAGIC LATERAL EXPLODE(e.line_items) AS items(item);

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Verify that all nested line items were flattened
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS bronze_events,
# MAGIC
# MAGIC     COALESCE(
# MAGIC         SUM(COALESCE(SIZE(line_items), 0)),
# MAGIC         0
# MAGIC     ) AS expected_line_items,
# MAGIC
# MAGIC     (
# MAGIC         SELECT COUNT(*)
# MAGIC         FROM workspace.silver.order_events_flattened
# MAGIC     ) AS actual_flattened_rows,
# MAGIC
# MAGIC     COUNT_IF(
# MAGIC         line_items IS NULL OR SIZE(line_items) = 0
# MAGIC     ) AS events_without_items
# MAGIC
# MAGIC FROM workspace.bronze.order_events;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 9 – Incremental Processing and Idempotency
# MAGIC
# MAGIC Inspect the existing incremental ingestion pipeline.
# MAGIC
# MAGIC Verify checkpoint-based processing, MERGE behavior,
# MAGIC duplicate prevention and downstream reporting integration.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Inspect the current incremental pipeline state
# MAGIC
# MAGIC SELECT
# MAGIC     'Original Silver' AS stage,
# MAGIC     COUNT(*) AS total_rows,
# MAGIC     COUNT(DISTINCT order_id) AS unique_orders
# MAGIC
# MAGIC FROM workspace.silver.orders_clean
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Incremental Bronze',
# MAGIC     COUNT(*),
# MAGIC     COUNT(DISTINCT order_id)
# MAGIC
# MAGIC FROM workspace.bronze.orders_incremental
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Incremental Silver',
# MAGIC     COUNT(*),
# MAGIC     COUNT(DISTINCT order_id)
# MAGIC
# MAGIC FROM workspace.silver.orders_incremental_clean;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Inspect incremental target table structure
# MAGIC
# MAGIC DESCRIBE TABLE
# MAGIC workspace.silver.orders_incremental_clean;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Initialize the consolidated Silver target
# MAGIC -- Preserve all existing historical orders
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC workspace.silver.capstone_orders_clean
# MAGIC USING DELTA
# MAGIC AS
# MAGIC
# MAGIC SELECT
# MAGIC     order_id,
# MAGIC     order_ts,
# MAGIC     customer_id,
# MAGIC     product_id,
# MAGIC     store_id,
# MAGIC     quantity,
# MAGIC     unit_price,
# MAGIC     updated_ts,
# MAGIC     CAST(NULL AS STRING) AS payment_method
# MAGIC
# MAGIC FROM workspace.silver.orders_clean;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Identify the expected action for each incoming order
# MAGIC
# MAGIC SELECT
# MAGIC     s.order_id,
# MAGIC     t.quantity AS old_quantity,
# MAGIC     s.quantity AS new_quantity,
# MAGIC     t.updated_ts AS old_updated_ts,
# MAGIC     s.updated_ts AS new_updated_ts,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN t.order_id IS NULL
# MAGIC             THEN 'INSERT'
# MAGIC
# MAGIC         WHEN s.updated_ts > t.updated_ts
# MAGIC             THEN 'UPDATE'
# MAGIC
# MAGIC         ELSE 'SKIP'
# MAGIC
# MAGIC     END AS expected_action
# MAGIC
# MAGIC FROM workspace.silver.orders_incremental_clean AS s
# MAGIC
# MAGIC LEFT JOIN workspace.silver.capstone_orders_clean AS t
# MAGIC     ON s.order_id = t.order_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Apply incremental changes to the consolidated target
# MAGIC
# MAGIC MERGE INTO workspace.silver.capstone_orders_clean AS t
# MAGIC
# MAGIC USING workspace.silver.orders_incremental_clean AS s
# MAGIC
# MAGIC ON t.order_id = s.order_id
# MAGIC
# MAGIC -- Update existing orders only when the source is newer
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC     AND s.updated_ts > t.updated_ts
# MAGIC THEN UPDATE SET *
# MAGIC
# MAGIC -- Insert completely new orders
# MAGIC
# MAGIC WHEN NOT MATCHED
# MAGIC THEN INSERT *;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Validate consolidated orders after MERGE
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_orders,
# MAGIC
# MAGIC     COUNT(DISTINCT order_id) AS unique_orders,
# MAGIC
# MAGIC     COUNT(*) - COUNT(DISTINCT order_id)
# MAGIC         AS duplicate_orders,
# MAGIC
# MAGIC     SUM(quantity * unit_price) AS total_revenue,
# MAGIC
# MAGIC     COUNT_IF(payment_method IS NOT NULL)
# MAGIC         AS orders_with_payment_method
# MAGIC
# MAGIC FROM workspace.silver.capstone_orders_clean;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Reprocess the same incremental batch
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
# MAGIC -- Retrieve the existing enrichment view definition
# MAGIC
# MAGIC SHOW CREATE TABLE workspace.silver.orders_enriched;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Connect consolidated orders to reference datasets
# MAGIC
# MAGIC CREATE OR REPLACE VIEW
# MAGIC workspace.silver.orders_capstone_enriched AS
# MAGIC
# MAGIC SELECT
# MAGIC     o.*,
# MAGIC
# MAGIC     -- Product information
# MAGIC     p.product_name,
# MAGIC     p.category,
# MAGIC
# MAGIC     -- Customer information
# MAGIC     c.customer_name,
# MAGIC     c.segment,
# MAGIC     c.city,
# MAGIC     c.reference_source,
# MAGIC
# MAGIC     -- Store information
# MAGIC     s.store_name,
# MAGIC     s.region,
# MAGIC
# MAGIC     -- Reference quality flags
# MAGIC     p.product_id IS NOT NULL AS product_matched,
# MAGIC
# MAGIC     COALESCE(
# MAGIC         c.reference_source = 'source_file',
# MAGIC         FALSE
# MAGIC     ) AS customer_verified,
# MAGIC
# MAGIC     s.store_id IS NOT NULL AS store_matched,
# MAGIC
# MAGIC     -- Calculate order revenue
# MAGIC     o.quantity * o.unit_price AS revenue
# MAGIC
# MAGIC FROM workspace.silver.capstone_orders_clean AS o
# MAGIC
# MAGIC LEFT JOIN workspace.silver.products_reference AS p
# MAGIC     ON o.product_id = p.product_id
# MAGIC
# MAGIC LEFT JOIN workspace.silver.customers_reference AS c
# MAGIC     ON o.customer_id = c.customer_id
# MAGIC
# MAGIC LEFT JOIN workspace.silver.stores_reference AS s
# MAGIC     ON UPPER(TRIM(o.store_id)) = s.store_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Validate consolidated order enrichment
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_orders,
# MAGIC
# MAGIC     COUNT(DISTINCT order_id) AS unique_orders,
# MAGIC
# MAGIC     COUNT(*) - COUNT(DISTINCT order_id)
# MAGIC         AS duplicate_orders,
# MAGIC
# MAGIC     SUM(revenue) AS total_revenue,
# MAGIC
# MAGIC     COUNT_IF(NOT store_matched)
# MAGIC         AS unmatched_stores,
# MAGIC
# MAGIC     COUNT_IF(NOT product_matched)
# MAGIC         AS unmatched_products,
# MAGIC
# MAGIC     COUNT_IF(NOT customer_verified)
# MAGIC         AS unverified_customers,
# MAGIC
# MAGIC     COUNT_IF(NULLIF(TRIM(segment), '') IS NULL)
# MAGIC         AS missing_segments
# MAGIC
# MAGIC FROM workspace.silver.orders_capstone_enriched;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 10 – Data Quality and Reconciliation
# MAGIC
# MAGIC Inspect existing rejected records and validate
# MAGIC the handling of invalid and duplicate orders.
# MAGIC
# MAGIC Reconcile incoming records against accepted,
# MAGIC rejected and deduplicated records.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Inspect the original incremental input records
# MAGIC
# MAGIC SELECT *
# MAGIC FROM workspace.bronze.orders_incremental;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Inspect rejected records and rejection reasons
# MAGIC
# MAGIC SELECT *
# MAGIC FROM workspace.silver.orders_quarantine_day3;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Compare incoming, accepted and rejected records
# MAGIC
# MAGIC WITH counts AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         (
# MAGIC             SELECT COUNT(*)
# MAGIC             FROM workspace.bronze.orders_incremental
# MAGIC         ) AS source_records,
# MAGIC
# MAGIC         (
# MAGIC             SELECT COUNT(*)
# MAGIC             FROM workspace.silver.orders_incremental_clean
# MAGIC         ) AS accepted_records,
# MAGIC
# MAGIC         (
# MAGIC             SELECT COUNT(*)
# MAGIC             FROM workspace.silver.orders_quarantine_day3
# MAGIC         ) AS rejected_records
# MAGIC
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     source_records,
# MAGIC     accepted_records,
# MAGIC     rejected_records,
# MAGIC
# MAGIC     source_records
# MAGIC         - accepted_records
# MAGIC         - rejected_records
# MAGIC         AS remaining_records
# MAGIC
# MAGIC FROM counts;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Final capstone batch reconciliation
# MAGIC
# MAGIC SELECT
# MAGIC     CURRENT_TIMESTAMP() AS checked_at,
# MAGIC
# MAGIC     (SELECT COUNT(*)
# MAGIC      FROM workspace.bronze.orders_incremental)
# MAGIC         AS source_records,
# MAGIC
# MAGIC     (SELECT COUNT(*)
# MAGIC      FROM workspace.silver.orders_incremental_clean)
# MAGIC         AS accepted_records,
# MAGIC
# MAGIC     (SELECT COUNT(*)
# MAGIC      FROM workspace.silver.orders_quarantine_day3)
# MAGIC         AS rejected_records,
# MAGIC
# MAGIC     (SELECT COUNT(*)
# MAGIC      FROM workspace.silver.capstone_orders_clean)
# MAGIC         AS target_records;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE TABLE workspace.silver.orders_quarantine_day3;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC LIST '/Volumes/workspace/default/day1_data/day3/';

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC LIST '/Volumes/workspace/default/day1_data/day3/incoming_orders/';

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Compare historical orders before and after cleaning
# MAGIC
# MAGIC SELECT
# MAGIC     'Bronze Orders' AS stage,
# MAGIC     COUNT(*) AS total_orders,
# MAGIC     COUNT(DISTINCT order_id) AS unique_orders,
# MAGIC     SUM(
# MAGIC         TRY_CAST(quantity AS INT) *
# MAGIC         TRY_CAST(unit_price AS DECIMAL(18,2))
# MAGIC     ) AS total_revenue
# MAGIC
# MAGIC FROM workspace.bronze.orders
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Original Silver',
# MAGIC     COUNT(*),
# MAGIC     COUNT(DISTINCT order_id),
# MAGIC     SUM(quantity * unit_price)
# MAGIC
# MAGIC FROM workspace.silver.orders_clean;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Find additional orders in the original Silver table
# MAGIC
# MAGIC SELECT
# MAGIC     s.order_id,
# MAGIC     s.order_ts,
# MAGIC     s.customer_id,
# MAGIC     s.product_id,
# MAGIC     s.store_id,
# MAGIC     s.quantity,
# MAGIC     s.unit_price,
# MAGIC     s.quantity * s.unit_price AS revenue,
# MAGIC     s.updated_ts
# MAGIC
# MAGIC FROM workspace.silver.orders_clean AS s
# MAGIC
# MAGIC LEFT ANTI JOIN workspace.bronze.orders AS b
# MAGIC
# MAGIC     ON s.order_id = TRIM(b.order_id);

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Identify changes to existing historical orders
# MAGIC
# MAGIC WITH bronze_typed AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         TRIM(order_id) AS order_id,
# MAGIC         TRY_CAST(quantity AS INT) AS quantity,
# MAGIC         TRY_CAST(unit_price AS DECIMAL(18,2)) AS unit_price
# MAGIC
# MAGIC     FROM workspace.bronze.orders
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     s.order_id,
# MAGIC
# MAGIC     b.quantity AS original_quantity,
# MAGIC     s.quantity AS current_quantity,
# MAGIC
# MAGIC     b.unit_price AS original_price,
# MAGIC     s.unit_price AS current_price,
# MAGIC
# MAGIC     b.quantity * b.unit_price AS original_revenue,
# MAGIC
# MAGIC     s.quantity * s.unit_price AS current_revenue,
# MAGIC
# MAGIC     (s.quantity * s.unit_price) -
# MAGIC     (b.quantity * b.unit_price) AS revenue_difference
# MAGIC
# MAGIC FROM workspace.silver.orders_clean AS s
# MAGIC
# MAGIC INNER JOIN bronze_typed AS b
# MAGIC     ON s.order_id = b.order_id
# MAGIC
# MAGIC WHERE NOT (s.quantity <=> b.quantity)
# MAGIC    OR NOT (s.unit_price <=> b.unit_price);

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Compare equivalent inputs without modifying existing data
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS comparable_orders,
# MAGIC
# MAGIC     COUNT(DISTINCT s.order_id) AS unique_orders,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN b.order_id IS NOT NULL
# MAGIC             THEN TRY_CAST(b.quantity AS INT) *
# MAGIC                  TRY_CAST(b.unit_price AS DECIMAL(18,2))
# MAGIC
# MAGIC             ELSE s.quantity * s.unit_price
# MAGIC         END
# MAGIC     ) AS comparable_revenue
# MAGIC
# MAGIC FROM workspace.silver.capstone_orders_clean AS s
# MAGIC
# MAGIC LEFT JOIN workspace.bronze.orders AS b
# MAGIC     ON s.order_id = TRIM(b.order_id)
# MAGIC
# MAGIC WHERE s.order_id <> 'O_DAY2_TEST_001';

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 13 – Scheduling, Governance and Monitoring
# MAGIC
# MAGIC Verify pipeline execution history, incremental
# MAGIC reliability, access control and automation.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Inspect incremental operation history
# MAGIC
# MAGIC DESCRIBE HISTORY
# MAGIC workspace.silver.capstone_orders_clean
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Copy one existing order for testing
# MAGIC
# MAGIC CREATE OR REPLACE TABLE workspace.silver.capstone_merge_test
# MAGIC USING DELTA
# MAGIC AS
# MAGIC
# MAGIC SELECT *
# MAGIC FROM workspace.silver.capstone_orders_clean
# MAGIC WHERE order_id = 'DAY3_001';

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Test updating an existing order
# MAGIC
# MAGIC MERGE INTO workspace.silver.capstone_merge_test AS t
# MAGIC
# MAGIC USING (
# MAGIC     SELECT
# MAGIC         order_id,
# MAGIC         quantity + 1 AS quantity,
# MAGIC         updated_ts + INTERVAL 1 DAY AS updated_ts
# MAGIC
# MAGIC     FROM workspace.silver.capstone_orders_clean
# MAGIC     WHERE order_id = 'DAY3_001'
# MAGIC ) AS s
# MAGIC
# MAGIC ON t.order_id = s.order_id
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC     AND s.updated_ts > t.updated_ts
# MAGIC
# MAGIC THEN UPDATE SET
# MAGIC     t.quantity = s.quantity,
# MAGIC     t.updated_ts = s.updated_ts;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     order_id,
# MAGIC     quantity,
# MAGIC     unit_price,
# MAGIC     quantity * unit_price AS revenue,
# MAGIC     updated_ts
# MAGIC
# MAGIC FROM workspace.silver.capstone_merge_test;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Inspect Auto Loader file processing state
# MAGIC
# MAGIC SELECT *
# MAGIC FROM cloud_files_state(
# MAGIC     '/Volumes/workspace/default/day1_data/day3/checkpoint/'
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Inspect Gold table access permissions
# MAGIC
# MAGIC SHOW GRANTS ON TABLE
# MAGIC workspace.gold.capstone_store_sales;