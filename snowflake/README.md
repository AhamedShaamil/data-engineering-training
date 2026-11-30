# Day 6 – Snowflake Fundamentals

## Objective

Understand Snowflake architecture and recreate the raw data layer implemented in Databricks during Week 1.

## Completed Tasks

- Explored Snowflake and the Snowsight interface.
- Created an X-Small virtual warehouse named TRAINING_WH.
- Configured AUTO_SUSPEND and AUTO_RESUME.
- Created the RETAIL_TRAINING database.
- Created RAW, CLEAN and GOLD schemas.
- Created ORDERS, CUSTOMERS, PRODUCTS and STORES raw tables.
- Used VARCHAR data types to preserve source values before validation.
- Performed table structure, record count and warehouse configuration checks.

## Snowflake Architecture

Snowflake separates its architecture into three main layers:

- **Storage:** Stores and manages data.
- **Compute:** Virtual warehouses execute queries and transformations.
- **Cloud Services:** Manages authentication, metadata, security and query optimization.

## Training Environment

| Object | Configuration |
|---|---|
| Warehouse | TRAINING_WH |
| Warehouse Size | X-Small |
| Auto Suspend | 60 seconds |
| Auto Resume | Enabled |
| Database | RETAIL_TRAINING |
| Schemas | RAW, CLEAN, GOLD |
| Raw Tables | ORDERS, CUSTOMERS, PRODUCTS, STORES |

## Architectural Comparison

| Feature | Databricks | Snowflake |
|---|---|---|
| Storage | Delta Lake on cloud storage | Snowflake-managed native table storage |
| Compute | Spark and Photon | Virtual warehouses |
| Pipeline Tools | Auto Loader and Lakeflow | COPY INTO, Dynamic Tables, Streams and Tasks |

## Design Decisions

- Used separate schemas to organize data processing layers.
- Used VARCHAR columns to preserve source values.
- Configured automatic warehouse suspension to reduce unnecessary compute costs.
- Used IF NOT EXISTS to make object creation repeatable.

## Status

Day 6 completed. The Snowflake environment is prepared for Day 7 structured and semi-structured data ingestion.
