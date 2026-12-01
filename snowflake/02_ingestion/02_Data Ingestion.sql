-- Day 7: Loading Structured and Semi-Structured Data

-- Set the existing warehouse
USE WAREHOUSE TRAINING_WH;

-- Set the existing database
USE DATABASE RETAIL_TRAINING;

-- Set the RAW schema
USE SCHEMA RAW;

-- Verify the existing RAW tables
SHOW TABLES IN SCHEMA RETAIL_TRAINING.RAW;

-- STEP 2: Create named file formats

-- CSV file format for structured data
CREATE FILE FORMAT IF NOT EXISTS RAW.CSV_FORMAT
    TYPE = CSV
    FIELD_DELIMITER = ','
    SKIP_HEADER = 1
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    EMPTY_FIELD_AS_NULL = TRUE
    ERROR_ON_COLUMN_COUNT_MISMATCH = TRUE;

-- JSON file format for semi-structured data
CREATE FILE FORMAT IF NOT EXISTS RAW.JSON_FORMAT
    TYPE = JSON
    STRIP_OUTER_ARRAY = TRUE;

    -- Verify the created file formats
SHOW FILE FORMATS IN SCHEMA RETAIL_TRAINING.RAW;



-- STEP 3: Create an internal stage

-- Create a storage location for source files
CREATE STAGE IF NOT EXISTS RAW.RETAIL_STAGE
    DIRECTORY = (ENABLE = TRUE)
    COMMENT = 'Internal stage for retail CSV and JSON files';

    -- Verify the created stage
SHOW STAGES IN SCHEMA RETAIL_TRAINING.RAW;

-- Verify all uploaded source files
LIST @RAW.RETAIL_STAGE;



-- STEP 4: Upload and verify source files

-- Upload the following files through Snowsight:
-- orders.csv
-- customers.csv
-- products.csv
-- stores.csv
-- order_events.json

-- Destination: RAW.RETAIL_STAGE



-- STEP 5: Load structured CSV data

-- Validate orders.csv before ingestion
COPY INTO RAW.ORDERS
FROM @RAW.RETAIL_STAGE
FILES = ('orders.csv')
FILE_FORMAT = (FORMAT_NAME = 'RAW.CSV_FORMAT')
VALIDATION_MODE = RETURN_ALL_ERRORS;

-- Load orders.csv into the RAW orders table
COPY INTO RAW.ORDERS
FROM @RAW.RETAIL_STAGE
FILES = ('orders.csv')
FILE_FORMAT = (FORMAT_NAME = 'RAW.CSV_FORMAT')
ON_ERROR = ABORT_STATEMENT;

-- Verify total loaded records
SELECT COUNT(*) AS total_orders
FROM RAW.ORDERS;

-- Preview the loaded records
SELECT *
FROM RAW.ORDERS
LIMIT 10;

-- Validate customers.csv
COPY INTO RAW.CUSTOMERS
FROM @RAW.RETAIL_STAGE
FILES = ('customers.csv')
FILE_FORMAT = (FORMAT_NAME = 'RAW.CSV_FORMAT')
VALIDATION_MODE = RETURN_ALL_ERRORS;

-- Validate products.csv
COPY INTO RAW.PRODUCTS
FROM @RAW.RETAIL_STAGE
FILES = ('products.csv')
FILE_FORMAT = (FORMAT_NAME = 'RAW.CSV_FORMAT')
VALIDATION_MODE = RETURN_ALL_ERRORS;

-- Validate stores.csv
COPY INTO RAW.STORES
FROM @RAW.RETAIL_STAGE
FILES = ('stores.csv')
FILE_FORMAT = (FORMAT_NAME = 'RAW.CSV_FORMAT')
VALIDATION_MODE = RETURN_ALL_ERRORS;

-- Load customer reference data
COPY INTO RAW.CUSTOMERS
FROM @RAW.RETAIL_STAGE
FILES = ('customers.csv')
FILE_FORMAT = (FORMAT_NAME = 'RAW.CSV_FORMAT')
ON_ERROR = ABORT_STATEMENT;

-- Load product reference data
COPY INTO RAW.PRODUCTS
FROM @RAW.RETAIL_STAGE
FILES = ('products.csv')
FILE_FORMAT = (FORMAT_NAME = 'RAW.CSV_FORMAT')
ON_ERROR = ABORT_STATEMENT;

-- Load store reference data
COPY INTO RAW.STORES
FROM @RAW.RETAIL_STAGE
FILES = ('stores.csv')
FILE_FORMAT = (FORMAT_NAME = 'RAW.CSV_FORMAT')
ON_ERROR = ABORT_STATEMENT;



-- STEP 6: Row count reconciliation

-- Count records in all four RAW tables
SELECT 'ORDERS' AS table_name, COUNT(*) AS total_rows
FROM RAW.ORDERS

UNION ALL

SELECT 'CUSTOMERS', COUNT(*)
FROM RAW.CUSTOMERS

UNION ALL

SELECT 'PRODUCTS', COUNT(*)
FROM RAW.PRODUCTS

UNION ALL

SELECT 'STORES', COUNT(*)
FROM RAW.STORES;

-- Compare source CSV counts with loaded table counts

WITH source_counts AS (
    SELECT 'ORDERS' AS table_name, COUNT(*) AS source_rows
    FROM @RAW.RETAIL_STAGE/orders.csv
    (FILE_FORMAT => 'RAW.CSV_FORMAT')

    UNION ALL

    SELECT 'CUSTOMERS', COUNT(*)
    FROM @RAW.RETAIL_STAGE/customers.csv
    (FILE_FORMAT => 'RAW.CSV_FORMAT')

    UNION ALL

    SELECT 'PRODUCTS', COUNT(*)
    FROM @RAW.RETAIL_STAGE/products.csv
    (FILE_FORMAT => 'RAW.CSV_FORMAT')

    UNION ALL

    SELECT 'STORES', COUNT(*)
    FROM @RAW.RETAIL_STAGE/stores.csv
    (FILE_FORMAT => 'RAW.CSV_FORMAT')
),

target_counts AS (
    SELECT 'ORDERS' AS table_name, COUNT(*) AS target_rows
    FROM RAW.ORDERS

    UNION ALL

    SELECT 'CUSTOMERS', COUNT(*) FROM RAW.CUSTOMERS

    UNION ALL

    SELECT 'PRODUCTS', COUNT(*) FROM RAW.PRODUCTS

    UNION ALL

    SELECT 'STORES', COUNT(*) FROM RAW.STORES
)

-- Compare and validate counts
SELECT
    s.table_name,
    s.source_rows,
    t.target_rows,
    s.source_rows - t.target_rows AS difference,
    CASE
        WHEN s.source_rows = t.target_rows THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status
FROM source_counts s
JOIN target_counts t
    ON s.table_name = t.table_name;

    

    -- STEP 7: Load semi-structured JSON data

-- Create a RAW table for JSON order events
CREATE TABLE IF NOT EXISTS RAW.ORDER_EVENTS (
    EVENT_DATA VARIANT
);

-- Load JSON order events from the internal stage
COPY INTO RAW.ORDER_EVENTS
FROM @RAW.RETAIL_STAGE
FILES = ('order_events.json')
FILE_FORMAT = (FORMAT_NAME = 'RAW.JSON_FORMAT')
ON_ERROR = ABORT_STATEMENT;

-- Count loaded JSON events
SELECT COUNT(*) AS total_events
FROM RAW.ORDER_EVENTS;

-- Preview the JSON structure
SELECT EVENT_DATA
FROM RAW.ORDER_EVENTS
LIMIT 5;

-- Compare source and target JSON record counts
WITH source_count AS (
    SELECT COUNT(*) AS source_rows
    FROM @RAW.RETAIL_STAGE/order_events.json
    (FILE_FORMAT => 'RAW.JSON_FORMAT')
),
target_count AS (
    SELECT COUNT(*) AS target_rows
    FROM RAW.ORDER_EVENTS
)
SELECT
    source_rows,
    target_rows,
    source_rows - target_rows AS difference,
    CASE
        WHEN source_rows = target_rows THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status
FROM source_count
CROSS JOIN target_count;



-- STEP 8: Extract semi-structured JSON data

-- Extract top-level JSON fields
SELECT
    EVENT_DATA:order_id::STRING AS order_id,
    EVENT_DATA:status::STRING AS status,
    EVENT_DATA:event_ts::TIMESTAMP_NTZ AS event_ts
FROM RAW.ORDER_EVENTS
LIMIT 10;

-- Convert nested JSON line items into individual rows
SELECT
    e.EVENT_DATA:order_id::STRING AS order_id,
    e.EVENT_DATA:status::STRING AS status,
    e.EVENT_DATA:event_ts::TIMESTAMP_NTZ AS event_ts,
    f.VALUE:product_id::STRING AS product_id,
    f.VALUE:quantity::INT AS quantity
FROM RAW.ORDER_EVENTS e,
LATERAL FLATTEN(INPUT => e.EVENT_DATA:line_items) f
ORDER BY order_id
LIMIT 10;

-- Compare expected line items with flattened rows
WITH expected AS (
    SELECT SUM(ARRAY_SIZE(EVENT_DATA:line_items))
        AS expected_rows
    FROM RAW.ORDER_EVENTS
),
actual AS (
    SELECT COUNT(*) AS flattened_rows
    FROM RAW.ORDER_EVENTS e,
    LATERAL FLATTEN(INPUT => e.EVENT_DATA:line_items) f
)
SELECT
    expected_rows,
    flattened_rows,
    expected_rows - flattened_rows AS difference,
    CASE
        WHEN expected_rows = flattened_rows THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status
FROM expected
CROSS JOIN actual;



-- STEP 9: Load error handling and recovery

-- Inspect previous CSV and JSON loading history
SELECT
    TABLE_NAME,
    FILE_NAME,
    STATUS,
    ROW_COUNT,
    ROW_PARSED,
    ERROR_COUNT,
    FIRST_ERROR_MESSAGE
FROM RETAIL_TRAINING.INFORMATION_SCHEMA.LOAD_HISTORY
WHERE SCHEMA_NAME = 'RAW'
ORDER BY LAST_LOAD_TIME DESC;

-- Create a temporary table with an incorrect structure
CREATE OR REPLACE TEMPORARY TABLE RAW.LOAD_ERROR_TEST (
    STORE_ID VARCHAR,
    STORE_NAME VARCHAR
);

-- Detect the column count mismatch
COPY INTO RAW.LOAD_ERROR_TEST
FROM @RAW.RETAIL_STAGE
FILES = ('stores.csv')
FILE_FORMAT = (FORMAT_NAME = 'RAW.CSV_FORMAT')
VALIDATION_MODE = RETURN_ALL_ERRORS;

-- Correct the missing column
ALTER TABLE RAW.LOAD_ERROR_TEST
ADD COLUMN REGION VARCHAR;

-- Validate again after correcting the structure
COPY INTO RAW.LOAD_ERROR_TEST
FROM @RAW.RETAIL_STAGE
FILES = ('stores.csv')
FILE_FORMAT = (FORMAT_NAME = 'RAW.CSV_FORMAT')
VALIDATION_MODE = RETURN_ALL_ERRORS;

-- Load the data after resolving the error
COPY INTO RAW.LOAD_ERROR_TEST
FROM @RAW.RETAIL_STAGE
FILES = ('stores.csv')
FILE_FORMAT = (FORMAT_NAME = 'RAW.CSV_FORMAT')
ON_ERROR = ABORT_STATEMENT;

-- Verify successful recovery
SELECT COUNT(*) AS recovered_rows
FROM RAW.LOAD_ERROR_TEST;


-- STEP 10: Snowpipe concepts

-- COPY INTO is used for manual or scheduled bulk loading.
-- Snowpipe supports continuous file-based ingestion.
-- Snowpipe uses Snowflake-managed serverless compute.
-- Automated ingestion can use cloud event notifications.
-- Snowpipe is suitable for frequently arriving source files.

-- For this training exercise, bulk COPY INTO was selected
-- because the source dataset was already available.

-- Snowpipe was studied conceptually and not deployed.

