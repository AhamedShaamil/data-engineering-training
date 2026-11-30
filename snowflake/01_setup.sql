-- Day 6: Snowflake Fundamentals
-- Step 1: Verify Snowflake connectivity

SELECT 'Snowflake is working' AS status;


-- Step 2: Create a cost-efficient training warehouse

CREATE WAREHOUSE IF NOT EXISTS TRAINING_WH
    WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = TRUE
    COMMENT = 'Warehouse for data engineering training';
    
    -- Verify warehouse creation and configuration

SHOW WAREHOUSES LIKE 'TRAINING_WH';

-- Set the active warehouse for our session

USE WAREHOUSE TRAINING_WH;

-- Verify the active warehouse

SELECT CURRENT_WAREHOUSE() AS active_warehouse;


-- Step 3: Create the retail training database

CREATE DATABASE IF NOT EXISTS RETAIL_TRAINING
    COMMENT = 'Retail data engineering training database';

-- Set the active database

USE DATABASE RETAIL_TRAINING;

-- Create RAW schema for original source data

CREATE SCHEMA IF NOT EXISTS RAW
    COMMENT = 'Raw source data layer';

-- Create CLEAN schema for validated and cleaned data

CREATE SCHEMA IF NOT EXISTS CLEAN
    COMMENT = 'Validated and cleaned data layer';

-- Create GOLD schema for business-ready data

CREATE SCHEMA IF NOT EXISTS GOLD
    COMMENT = 'Business-ready aggregated data layer';

    -- Verify database creation

SHOW DATABASES LIKE 'RETAIL_TRAINING';

-- Verify schema creation
SHOW SCHEMAS IN DATABASE RETAIL_TRAINING;


-- Step 4: Create raw source tables

USE WAREHOUSE TRAINING_WH;
USE DATABASE RETAIL_TRAINING;
USE SCHEMA RAW;

-- Create raw orders table
-- Preserve source values before cleaning and type casting

CREATE TABLE IF NOT EXISTS RAW.ORDERS (
    order_id VARCHAR,
    order_ts VARCHAR,
    customer_id VARCHAR,
    product_id VARCHAR,
    store_id VARCHAR,
    quantity VARCHAR,
    unit_price VARCHAR,
    updated_ts VARCHAR
);

-- Create raw customer reference table

CREATE TABLE IF NOT EXISTS RAW.CUSTOMERS (
    customer_id VARCHAR,
    customer_name VARCHAR,
    segment VARCHAR,
    city VARCHAR,
    created_date VARCHAR
);

-- Create raw product reference table

CREATE TABLE IF NOT EXISTS RAW.PRODUCTS (
    product_id VARCHAR,
    product_name VARCHAR,
    category VARCHAR,
    unit_price VARCHAR,
    active_flag VARCHAR
);

-- Create raw store reference table

CREATE TABLE IF NOT EXISTS RAW.STORES (
    store_id VARCHAR,
    store_name VARCHAR,
    region VARCHAR
);

-- Verify that all raw tables exist

SHOW TABLES IN SCHEMA RETAIL_TRAINING.RAW;

-- Verify column names and data types

DESCRIBE TABLE RETAIL_TRAINING.RAW.ORDERS;


-- Step 5: Final validation
-- Verify raw tables and their column counts

SELECT
    table_name,
    COUNT(*) AS column_count
FROM RETAIL_TRAINING.INFORMATION_SCHEMA.COLUMNS
WHERE table_schema = 'RAW'
GROUP BY table_name
ORDER BY table_name;

-- Verify raw table record counts before ingestion

SELECT 'ORDERS' AS table_name, COUNT(*) AS total_records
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

-- Verify warehouse size and cost-control settings

SHOW WAREHOUSES LIKE 'TRAINING_WH';

