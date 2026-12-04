-- Set the existing training environment

USE WAREHOUSE TRAINING_WH;

USE DATABASE RETAIL_TRAINING;

USE SCHEMA CLEAN;

-- Inspect the existing Snowflake pipeline

SELECT
    table_schema,
    table_name,
    table_type

FROM RETAIL_TRAINING.INFORMATION_SCHEMA.TABLES

WHERE table_schema IN ('RAW', 'CLEAN', 'GOLD')

ORDER BY table_schema, table_name;

-- Identify available business attributes

SELECT
    table_schema,
    table_name,

    LISTAGG(column_name, ', ')
        WITHIN GROUP (ORDER BY ordinal_position)
        AS available_columns

FROM RETAIL_TRAINING.INFORMATION_SCHEMA.COLUMNS

WHERE table_schema IN ('RAW', 'CLEAN', 'GOLD')

GROUP BY table_schema, table_name

ORDER BY table_schema, table_name;

-- Inspect existing declarative pipeline objects

SHOW DYNAMIC TABLES IN DATABASE RETAIL_TRAINING;

-- Compare historical and incremental order data

SELECT
    'RAW Orders' AS stage,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT order_id) AS unique_orders,
    SUM(
        TRY_TO_DECIMAL(TO_VARCHAR(quantity), 18, 0) *
        TRY_TO_DECIMAL(TO_VARCHAR(unit_price), 18, 2)
    ) AS total_revenue
FROM RAW.ORDERS

UNION ALL

SELECT
    'Clean Orders',
    COUNT(*),
    COUNT(DISTINCT order_id),
    SUM(quantity * unit_price)
FROM CLEAN.ORDERS_CLEAN

UNION ALL

SELECT
    'Incremental Orders',
    COUNT(*),
    COUNT(DISTINCT order_id),
    SUM(quantity * unit_price)
FROM CLEAN.ORDERS_INCREMENTAL;

-- Validate reference datasets before joining

SELECT
    'Customers' AS reference_table,
    COUNT(*) AS total_records,
    COUNT(DISTINCT NULLIF(TRIM(customer_id), ''))
        AS unique_ids
FROM RAW.CUSTOMERS

UNION ALL

SELECT
    'Products',
    COUNT(*),
    COUNT(DISTINCT NULLIF(TRIM(product_id), ''))
FROM RAW.PRODUCTS

UNION ALL

SELECT
    'Stores',
    COUNT(*),
    COUNT(DISTINCT NULLIF(UPPER(TRIM(store_id)), ''))
FROM RAW.STORES;

-- Inspect existing incremental order data

SELECT *
FROM CLEAN.ORDERS_INCREMENTAL
LIMIT 10;

-- Create the complete enriched orders view

CREATE OR REPLACE VIEW
CLEAN.ORDERS_CAPSTONE_ENRICHED AS

SELECT
    o.order_id,
    o.order_ts,
    o.customer_id,
    o.product_id,
    o.store_id,
    o.quantity,
    o.unit_price,
    o.updated_ts,

    -- Customer information
    TRIM(c.customer_name) AS customer_name,
    NULLIF(TRIM(c.segment), '') AS segment,

    -- Product information
    TRIM(p.product_name) AS product_name,
    NULLIF(TRIM(p.category), '') AS category,

    -- Store information
    TRIM(s.store_name) AS store_name,
    NULLIF(TRIM(s.region), '') AS region,

    -- Reference quality flags
    c.customer_id IS NOT NULL AS customer_matched,
    p.product_id IS NOT NULL AS product_matched,
    s.store_id IS NOT NULL AS store_matched,

    -- Calculate revenue
    o.quantity * o.unit_price AS revenue

FROM CLEAN.CAPSTONE_ORDERS_CLEAN AS o

LEFT JOIN RAW.CUSTOMERS AS c
    ON TRIM(o.customer_id) = TRIM(c.customer_id)

LEFT JOIN RAW.PRODUCTS AS p
    ON TRIM(o.product_id) = TRIM(p.product_id)

LEFT JOIN RAW.STORES AS s
    ON UPPER(TRIM(o.store_id)) =
       UPPER(TRIM(s.store_id));

       -- Validate enriched data

SELECT
    COUNT(*) AS total_orders,

    COUNT(DISTINCT order_id) AS unique_orders,

    SUM(revenue) AS total_revenue,

    COUNT(CASE WHEN NOT customer_matched
        THEN 1 END) AS unmatched_customers,

    COUNT(CASE WHEN NOT product_matched
        THEN 1 END) AS unmatched_products,

    COUNT(CASE WHEN NOT store_matched
        THEN 1 END) AS unmatched_stores,

    COUNT(CASE WHEN segment IS NULL
        THEN 1 END) AS missing_segments,

    COUNT(CASE WHEN category IS NULL
        THEN 1 END) AS missing_categories,

    COUNT(CASE WHEN region IS NULL
        THEN 1 END) AS missing_regions

FROM CLEAN.ORDERS_CAPSTONE_ENRICHED;

-- Daily sales by store and region

CREATE OR REPLACE TABLE
GOLD.CAPSTONE_STORE_SALES AS

SELECT
    CAST(order_ts AS DATE) AS sales_date,
    store_id,
    store_name,
    region,

    COUNT(DISTINCT order_id) AS total_orders,
    SUM(quantity) AS total_units,
    SUM(revenue) AS total_revenue

FROM CLEAN.ORDERS_CAPSTONE_ENRICHED

GROUP BY
    CAST(order_ts AS DATE),
    store_id,
    store_name,
    region;

    -- Daily sales by product category

CREATE OR REPLACE TABLE
GOLD.CAPSTONE_CATEGORY_SALES AS

SELECT
    CAST(order_ts AS DATE) AS sales_date,
    category,

    COUNT(DISTINCT order_id) AS total_orders,
    SUM(quantity) AS total_units,
    SUM(revenue) AS total_revenue

FROM CLEAN.ORDERS_CAPSTONE_ENRICHED

GROUP BY
    CAST(order_ts AS DATE),
    category;

    -- Revenue and average order value by segment

CREATE OR REPLACE TABLE
GOLD.CAPSTONE_SEGMENT_SALES AS

SELECT
    segment,

    COUNT(DISTINCT customer_id) AS total_customers,
    COUNT(DISTINCT order_id) AS total_orders,
    SUM(quantity) AS total_units,
    SUM(revenue) AS total_revenue,

    ROUND(
        SUM(revenue) /
        NULLIF(COUNT(DISTINCT order_id), 0),
        2
    ) AS avg_order_value

FROM CLEAN.ORDERS_CAPSTONE_ENRICHED

GROUP BY segment;

-- Reconcile revenue across CLEAN and GOLD layers

SELECT
    'Clean Enriched' AS report,
    SUM(revenue) AS total_revenue
FROM CLEAN.ORDERS_CAPSTONE_ENRICHED

UNION ALL

SELECT
    'Gold Store Sales',
    SUM(total_revenue)
FROM GOLD.CAPSTONE_STORE_SALES

UNION ALL

SELECT
    'Gold Category Sales',
    SUM(total_revenue)
FROM GOLD.CAPSTONE_CATEGORY_SALES

UNION ALL

SELECT
    'Gold Segment Sales',
    SUM(total_revenue)
FROM GOLD.CAPSTONE_SEGMENT_SALES;

-- Check available source files

LIST @RETAIL_TRAINING.RAW.RETAIL_STAGE;

-- Inspect existing change-tracking streams

SHOW STREAMS IN DATABASE RETAIL_TRAINING;

-- Inspect existing scheduled tasks

SHOW TASKS IN DATABASE RETAIL_TRAINING;

-- Inspect existing task logic

SHOW TASKS IN SCHEMA RETAIL_TRAINING.CLEAN
->>
SELECT
    "name",
    "state",
    "schedule",
    "condition",
    "definition"
FROM $1;

-- Retrieve the complete Task creation code

SELECT GET_DDL(
    'TASK',
    'RETAIL_TRAINING.CLEAN.PROCESS_ORDERS_TASK'
) AS task_definition;


-- Step 18: Create a separate raw incremental table

CREATE TABLE IF NOT EXISTS RAW.CAPSTONE_ORDERS_BATCH (
    ORDER_ID VARCHAR,
    ORDER_TS VARCHAR,
    CUSTOMER_ID VARCHAR,
    PRODUCT_ID VARCHAR,
    STORE_ID VARCHAR,
    QUANTITY VARCHAR,
    UNIT_PRICE VARCHAR,
    UPDATED_TS VARCHAR,
    PAYMENT_METHOD VARCHAR,
    SOURCE_FILE VARCHAR,
    SOURCE_ROW_NUMBER NUMBER
);

-- Step 19: Track incoming records

CREATE STREAM IF NOT EXISTS RAW.CAPSTONE_BATCH_STREAM
ON TABLE RAW.CAPSTONE_ORDERS_BATCH
APPEND_ONLY = TRUE;

-- Step 20: Ingest incremental CSV files

COPY INTO RAW.CAPSTONE_ORDERS_BATCH

FROM @RAW.RETAIL_STAGE

FILES = (
    'orders_20260901.csv',
    'orders_20260902.csv'
)

FILE_FORMAT = (
    TYPE = CSV
    PARSE_HEADER = TRUE
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    EMPTY_FIELD_AS_NULL = TRUE
    ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE
)

MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE

INCLUDE_METADATA = (
    SOURCE_FILE = METADATA$FILENAME,
    SOURCE_ROW_NUMBER = METADATA$FILE_ROW_NUMBER
)

ON_ERROR = ABORT_STATEMENT
FORCE = FALSE;

-- Step 21: Validate incremental source data

SELECT *
FROM RAW.CAPSTONE_ORDERS_BATCH
ORDER BY SOURCE_FILE, SOURCE_ROW_NUMBER;

-- Step 22: Create a durable processing inbox

CREATE TABLE IF NOT EXISTS RAW.CAPSTONE_BATCH_INBOX
LIKE RAW.CAPSTONE_ORDERS_BATCH;

-- Step 23: Capture newly arrived records from the Stream

INSERT INTO RAW.CAPSTONE_BATCH_INBOX

SELECT
    ORDER_ID,
    ORDER_TS,
    CUSTOMER_ID,
    PRODUCT_ID,
    STORE_ID,
    QUANTITY,
    UNIT_PRICE,
    UPDATED_TS,
    PAYMENT_METHOD,
    SOURCE_FILE,
    SOURCE_ROW_NUMBER

FROM RAW.CAPSTONE_BATCH_STREAM;

-- Step 24: Validate and classify incremental records

CREATE OR REPLACE VIEW CLEAN.CAPSTONE_BATCH_VALIDATED AS

WITH TYPED AS (

    -- Convert raw values into suitable data types

    SELECT
        NULLIF(TRIM(b.ORDER_ID), '') AS ORDER_ID,
        TRY_TO_TIMESTAMP_NTZ(b.ORDER_TS) AS ORDER_TS,
        NULLIF(TRIM(b.CUSTOMER_ID), '') AS CUSTOMER_ID,
        NULLIF(TRIM(b.PRODUCT_ID), '') AS PRODUCT_ID,
        UPPER(NULLIF(TRIM(b.STORE_ID), '')) AS STORE_ID,
        TRY_TO_NUMBER(b.QUANTITY, 38, 0) AS QUANTITY,
        TRY_TO_DECIMAL(b.UNIT_PRICE, 18, 2) AS UNIT_PRICE,
        TRY_TO_TIMESTAMP_NTZ(b.UPDATED_TS) AS UPDATED_TS,
        b.PAYMENT_METHOD,
        b.SOURCE_FILE,
        b.SOURCE_ROW_NUMBER,

        OBJECT_CONSTRUCT_KEEP_NULL(b.*) AS RAW_RECORD

    FROM RAW.CAPSTONE_BATCH_INBOX AS b
),

VALIDATED AS (

    -- Identify business data quality failures

    SELECT
        t.*,

        CASE
            WHEN t.ORDER_ID IS NULL
                THEN 'Missing order ID'

            WHEN t.PRODUCT_ID IS NULL
                THEN 'Missing product ID'

            WHEN t.CUSTOMER_ID IS NULL
                THEN 'Missing customer ID'

            WHEN t.STORE_ID IS NULL
                THEN 'Missing store ID'

            WHEN t.ORDER_TS IS NULL
                THEN 'Invalid date'

            WHEN t.UPDATED_TS IS NULL
                THEN 'Invalid updated timestamp'

            WHEN t.QUANTITY IS NULL OR t.QUANTITY <= 0
                THEN 'Invalid quantity'

            WHEN t.UNIT_PRICE IS NULL OR t.UNIT_PRICE < 0
                THEN 'Invalid price'

            WHEN c.CUSTOMER_ID IS NULL
                THEN 'Unknown customer'

            WHEN p.PRODUCT_ID IS NULL
                THEN 'Unknown product'

            WHEN s.STORE_ID IS NULL
                THEN 'Unknown store'

            ELSE NULL

        END AS VALIDATION_REASON

    FROM TYPED AS t

    LEFT JOIN RAW.CUSTOMERS AS c
        ON t.CUSTOMER_ID = TRIM(c.CUSTOMER_ID)

    LEFT JOIN RAW.PRODUCTS AS p
        ON t.PRODUCT_ID = TRIM(p.PRODUCT_ID)

    LEFT JOIN RAW.STORES AS s
        ON t.STORE_ID = UPPER(TRIM(s.STORE_ID))
),

RANKED AS (

    -- Rank valid records separately from invalid records

    SELECT
        *,

        ROW_NUMBER() OVER (
            PARTITION BY
                ORDER_ID,
                IFF(VALIDATION_REASON IS NULL, 0, 1)

            ORDER BY
                UPDATED_TS DESC NULLS LAST,
                SOURCE_FILE,
                SOURCE_ROW_NUMBER

        ) AS ROW_NUM

    FROM VALIDATED
)

-- Assign final rejection reasons

SELECT
    *,

    QUANTITY * UNIT_PRICE AS REVENUE,

    CASE
        WHEN VALIDATION_REASON IS NOT NULL
            THEN VALIDATION_REASON

        WHEN ROW_NUM > 1
            THEN 'Duplicate order ID'

        ELSE NULL

    END AS REJECTION_REASON

FROM RANKED;

-- Step 25: Verify accepted and rejected records

SELECT
    COALESCE(REJECTION_REASON, 'Accepted') AS OUTCOME,
    COUNT(*) AS TOTAL_RECORDS

FROM CLEAN.CAPSTONE_BATCH_VALIDATED

GROUP BY OUTCOME
ORDER BY OUTCOME;

-- Step 26: Create the rejected records table

CREATE TABLE IF NOT EXISTS CLEAN.CAPSTONE_QUARANTINE (
    ORDER_ID VARCHAR,
    SOURCE_FILE VARCHAR,
    SOURCE_ROW_NUMBER NUMBER,
    RAW_RECORD VARIANT,
    REJECTION_REASON VARCHAR,
    PROCESSED_AT TIMESTAMP_LTZ
);

-- Step 27: Persist rejected records without duplicates

MERGE INTO CLEAN.CAPSTONE_QUARANTINE AS T

USING (
    SELECT
        ORDER_ID,
        SOURCE_FILE,
        SOURCE_ROW_NUMBER,
        RAW_RECORD,
        REJECTION_REASON

    FROM CLEAN.CAPSTONE_BATCH_VALIDATED
    WHERE REJECTION_REASON IS NOT NULL
) AS S

ON T.SOURCE_FILE = S.SOURCE_FILE
AND T.SOURCE_ROW_NUMBER = S.SOURCE_ROW_NUMBER

WHEN NOT MATCHED THEN INSERT (
    ORDER_ID,
    SOURCE_FILE,
    SOURCE_ROW_NUMBER,
    RAW_RECORD,
    REJECTION_REASON,
    PROCESSED_AT
)
VALUES (
    S.ORDER_ID,
    S.SOURCE_FILE,
    S.SOURCE_ROW_NUMBER,
    S.RAW_RECORD,
    S.REJECTION_REASON,
    CURRENT_TIMESTAMP()
);

-- Step 28: Preserve historical orders in a capstone target

CREATE TABLE IF NOT EXISTS
CLEAN.CAPSTONE_ORDERS_CLEAN AS

SELECT
    ORDER_ID,
    ORDER_TS,
    CUSTOMER_ID,
    PRODUCT_ID,
    STORE_ID,
    QUANTITY,
    UNIT_PRICE,
    UPDATED_TS,
    REVENUE,

    CAST(NULL AS VARCHAR) AS PAYMENT_METHOD

FROM CLEAN.ORDERS_INCREMENTAL;

-- Step 29: Integrate accepted incremental orders

MERGE INTO CLEAN.CAPSTONE_ORDERS_CLEAN AS T

USING (
    SELECT
        ORDER_ID,
        ORDER_TS,
        CUSTOMER_ID,
        PRODUCT_ID,
        STORE_ID,
        QUANTITY,
        UNIT_PRICE,
        UPDATED_TS,
        REVENUE,
        PAYMENT_METHOD

    FROM CLEAN.CAPSTONE_BATCH_VALIDATED
    WHERE REJECTION_REASON IS NULL
) AS S

ON T.ORDER_ID = S.ORDER_ID

-- Update only if the incoming record is newer

WHEN MATCHED
    AND S.UPDATED_TS > T.UPDATED_TS

THEN UPDATE ALL BY NAME

-- Insert new orders

WHEN NOT MATCHED

THEN INSERT ALL BY NAME;

-- Step 30: Reconcile the incremental batch

SELECT
    CURRENT_TIMESTAMP() AS CHECKED_AT,

    (SELECT COUNT(*)
     FROM RAW.CAPSTONE_ORDERS_BATCH)
        AS SOURCE_RECORDS,

    (SELECT COUNT(*)
     FROM CLEAN.CAPSTONE_BATCH_VALIDATED
     WHERE REJECTION_REASON IS NULL)
        AS ACCEPTED_RECORDS,

    (SELECT COUNT(*)
     FROM CLEAN.CAPSTONE_QUARANTINE)
        AS REJECTED_RECORDS,

    COUNT(*) AS TARGET_RECORDS,

    COUNT(DISTINCT ORDER_ID) AS UNIQUE_ORDERS,

    COUNT(*) - COUNT(DISTINCT ORDER_ID)
        AS DUPLICATE_ORDERS,

    SUM(REVENUE) AS TOTAL_REVENUE,

    COUNT(PAYMENT_METHOD)
        AS ORDERS_WITH_PAYMENT_METHOD

FROM CLEAN.CAPSTONE_ORDERS_CLEAN;


-- Monitor existing scheduled task executions

SELECT
    NAME,
    STATE,
    SCHEDULED_TIME,
    COMPLETED_TIME,
    ERROR_MESSAGE

FROM TABLE(
    RETAIL_TRAINING.INFORMATION_SCHEMA.TASK_HISTORY(
        TASK_NAME => 'PROCESS_ORDERS_TASK',
        RESULT_LIMIT => 20
    )
)

ORDER BY SCHEDULED_TIME DESC;


-- Create an isolated test table

CREATE OR REPLACE TABLE CLEAN.CAPSTONE_MERGE_TEST AS

SELECT *
FROM CLEAN.CAPSTONE_ORDERS_CLEAN
WHERE ORDER_ID = 'DAY3_001';

-- Apply a newer order update

MERGE INTO CLEAN.CAPSTONE_MERGE_TEST AS T

USING (
    SELECT
        ORDER_ID,
        QUANTITY + 1 AS QUANTITY,
        (QUANTITY + 1) * UNIT_PRICE AS REVENUE,
        DATEADD(DAY, 1, UPDATED_TS) AS UPDATED_TS

    FROM CLEAN.CAPSTONE_ORDERS_CLEAN
    WHERE ORDER_ID = 'DAY3_001'
) AS S

ON T.ORDER_ID = S.ORDER_ID

WHEN MATCHED
    AND S.UPDATED_TS > T.UPDATED_TS

THEN UPDATE SET
    T.QUANTITY = S.QUANTITY,
    T.REVENUE = S.REVENUE,
    T.UPDATED_TS = S.UPDATED_TS;

--validate
    SELECT
    ORDER_ID,
    QUANTITY,
    UNIT_PRICE,
    REVENUE,
    UPDATED_TS

FROM CLEAN.CAPSTONE_MERGE_TEST;



-- Automate capstone MERGE and Gold reporting

CREATE OR REPLACE TASK CLEAN.CAPSTONE_REFRESH_TASK

WAREHOUSE = TRAINING_WH

SCHEDULE = 'USING CRON 0 17 * * * Asia/Colombo'

AS

BEGIN

    -- 1. Merge accepted incremental orders

    MERGE INTO CLEAN.CAPSTONE_ORDERS_CLEAN AS T
    USING (
        SELECT
            ORDER_ID, ORDER_TS, CUSTOMER_ID,
            PRODUCT_ID, STORE_ID, QUANTITY,
            UNIT_PRICE, UPDATED_TS, REVENUE,
            PAYMENT_METHOD
        FROM CLEAN.CAPSTONE_BATCH_VALIDATED
        WHERE REJECTION_REASON IS NULL
    ) AS S

    ON T.ORDER_ID = S.ORDER_ID

    WHEN MATCHED AND S.UPDATED_TS > T.UPDATED_TS
    THEN UPDATE ALL BY NAME

    WHEN NOT MATCHED
    THEN INSERT ALL BY NAME;

    -- 2. Refresh store sales

    INSERT OVERWRITE INTO GOLD.CAPSTONE_STORE_SALES

    SELECT
        CAST(ORDER_TS AS DATE),
        STORE_ID,
        STORE_NAME,
        REGION,
        COUNT(DISTINCT ORDER_ID),
        SUM(QUANTITY),
        SUM(REVENUE)
    FROM CLEAN.ORDERS_CAPSTONE_ENRICHED

    GROUP BY
        CAST(ORDER_TS AS DATE),
        STORE_ID, STORE_NAME, REGION;

    -- 3. Refresh category sales

    INSERT OVERWRITE INTO GOLD.CAPSTONE_CATEGORY_SALES

    SELECT
        CAST(ORDER_TS AS DATE),
        CATEGORY,
        COUNT(DISTINCT ORDER_ID),
        SUM(QUANTITY),
        SUM(REVENUE)
    FROM CLEAN.ORDERS_CAPSTONE_ENRICHED

    GROUP BY CAST(ORDER_TS AS DATE), CATEGORY;

    -- 4. Refresh segment sales

    INSERT OVERWRITE INTO GOLD.CAPSTONE_SEGMENT_SALES

    SELECT
        SEGMENT,
        COUNT(DISTINCT CUSTOMER_ID),
        COUNT(DISTINCT ORDER_ID),
        SUM(QUANTITY),
        SUM(REVENUE),
        ROUND(
            SUM(REVENUE) /
            NULLIF(COUNT(DISTINCT ORDER_ID), 0), 2
        )
    FROM CLEAN.ORDERS_CAPSTONE_ENRICHED

    GROUP BY SEGMENT;

END;

EXECUTE TASK CLEAN.CAPSTONE_REFRESH_TASK;

SELECT
    NAME,
    STATE,
    SCHEDULED_TIME,
    COMPLETED_TIME,
    ERROR_MESSAGE

FROM TABLE(
    RETAIL_TRAINING.INFORMATION_SCHEMA.TASK_HISTORY(
        TASK_NAME => 'CAPSTONE_REFRESH_TASK',
        RESULT_LIMIT => 10
    )
)

ORDER BY SCHEDULED_TIME DESC;


-- Inspect Gold table access permissions

SHOW GRANTS ON TABLE
RETAIL_TRAINING.GOLD.CAPSTONE_STORE_SALES;


-- Create a read-only business reporting role

USE ROLE ACCOUNTADMIN;

CREATE ROLE IF NOT EXISTS CAPSTONE_GOLD_READER;

-- Allow access to required resources

GRANT USAGE ON WAREHOUSE TRAINING_WH
TO ROLE CAPSTONE_GOLD_READER;

GRANT USAGE ON DATABASE RETAIL_TRAINING
TO ROLE CAPSTONE_GOLD_READER;

GRANT USAGE ON SCHEMA RETAIL_TRAINING.GOLD
TO ROLE CAPSTONE_GOLD_READER;

-- Grant read-only access to the three reports

GRANT SELECT ON TABLE GOLD.CAPSTONE_STORE_SALES
TO ROLE CAPSTONE_GOLD_READER;

GRANT SELECT ON TABLE GOLD.CAPSTONE_CATEGORY_SALES
TO ROLE CAPSTONE_GOLD_READER;

GRANT SELECT ON TABLE GOLD.CAPSTONE_SEGMENT_SALES
TO ROLE CAPSTONE_GOLD_READER;


-- Verify the reporting role permissions

SHOW GRANTS TO ROLE CAPSTONE_GOLD_READER;