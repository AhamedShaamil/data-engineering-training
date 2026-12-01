# Snowflake – Data Engineering Training

## Overview

This repository documents my hands-on data engineering internship training using Snowflake, SQL and modern data pipeline techniques.

The objective is to recreate the retail data pipeline implemented in Databricks during Week 1 using Snowflake's native capabilities.

---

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

Day 6 completed.

---

# Day 7 – Loading Structured and Semi-Structured Data

## Objective

Implement structured and semi-structured data ingestion using Snowflake stages, named file formats, COPY INTO, VARIANT and LATERAL FLATTEN.

## Completed Tasks

- Verified the existing Snowflake training environment.
- Created named CSV and JSON file formats.
- Created an internal stage named RETAIL_STAGE.
- Uploaded five retail source files.
- Validated CSV files before ingestion.
- Loaded orders, customers, products and stores using COPY INTO.
- Performed source-to-target row count reconciliation.
- Loaded JSON order events into a VARIANT column.
- Extracted JSON fields using Snowflake SQL.
- Flattened nested JSON arrays using LATERAL FLATTEN.
- Reviewed data loading history.
- Practiced load error detection and recovery using a temporary table.
- Explored the differences between bulk loading and Snowpipe continuous ingestion.

## Data Ingestion Architecture

```text
CSV and JSON Source Files
          |
          v
    RETAIL_STAGE
          |
          v
Named File Formats + COPY INTO
          |
          v
       RAW Layer
          |
          v
Reconciliation and Validation
```

## Snowflake Objects

| Object | Purpose |
|---|---|
| CSV_FORMAT | Parse structured CSV files |
| JSON_FORMAT | Parse semi-structured JSON files |
| RETAIL_STAGE | Store source files before ingestion |
| RAW.ORDER_EVENTS | Store JSON events using VARIANT |
| LOAD_ERROR_TEST | Temporary table for error recovery testing |

## Data Ingestion Results

| Table | Source Records | Loaded Records | Difference | Status |
|---|---:|---:|---:|---|
| ORDERS | 100,000 | 100,000 | 0 | PASS |
| CUSTOMERS | 500 | 500 | 0 | PASS |
| PRODUCTS | 30 | 30 | 0 | PASS |
| STORES | 10 | 10 | 0 | PASS |
| ORDER_EVENTS | 100 | 100 | 0 | PASS |
| **Total** | **100,640** | **100,640** | **0** | **PASS** |

## Additional Validation Results

| Validation | Result |
|---|---|
| Source file availability | 5/5 files |
| CSV reconciliation | 4/4 tables passed |
| JSON reconciliation | 100/100 records |
| Expected nested line items | 100 |
| Flattened line items | 100 |
| FLATTEN validation | PASS |
| Error recovery | 10 records recovered |

## Error Handling and Recovery

- Introduced a column count mismatch using a temporary test table.
- Used VALIDATION_MODE to inspect loading errors without inserting records.
- Corrected the target table structure by adding the missing column.
- Validated the corrected table structure and successfully loaded all 10 store records.
- Preserved the original RAW tables throughout the exercise.

## COPY INTO vs. Snowpipe

| Feature | COPY INTO | Snowpipe |
|---|---|---|
| Loading Method | Bulk ingestion | Continuous file ingestion |
| Execution | Manual or scheduled | Event or API-triggered |
| Compute | Virtual warehouse | Serverless compute |
| Use Case | Batch datasets | Frequently arriving files |

Snowpipe was studied conceptually and was not deployed during this exercise.

## Design Decisions

- Used named file formats to maintain reusable ingestion configurations.
- Used a single internal stage to simplify source file management.
- Used VARIANT to preserve the original JSON structure.
- Used LATERAL FLATTEN to extract nested line items.
- Used ABORT_STATEMENT to prevent loading when errors occur.
- Used temporary tables to isolate error recovery exercises.
- Avoided forced file reloading to reduce the risk of duplicate records.

## SQL Files

| File | Description |
|---|---|
| 01_setup.sql | Snowflake environment and RAW table setup |
| 02_ingestion.sql | CSV and JSON ingestion, reconciliation and error recovery |

## Execution Order

1. Execute 01_setup.sql.
2. Execute the file format and stage creation sections of 02_ingestion.sql.
3. Upload the five source files to RETAIL_STAGE using Snowsight.
4. Execute the remaining ingestion and validation sections.
5. Verify the reconciliation results.

## Status

Day 7 completed. All five source files were ingested, with 100,640 source records reconciled successfully.

The Snowflake RAW layer is prepared for Day 8 incremental processing using Dynamic Tables, Streams, Tasks and MERGE.
