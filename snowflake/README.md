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

## Status

Day 7 completed. All five source files were ingested, with 100,640 source records reconciled successfully.

The Snowflake RAW layer is prepared for incremental processing using Dynamic Tables, Streams, Tasks and MERGE.

---

# Day 8 – Incremental Snowflake Pipelines

## Objective

Recreate the Raw, Clean and Gold data processing flow using Snowflake's declarative and procedural pipeline patterns.

Implement automated transformations, Change Data Capture (CDC), scheduled execution and incremental processing.

## Completed Tasks

- Verified the existing Snowflake training environment and source data.
- Created a Clean orders Dynamic Table.
- Implemented data type conversion, null handling and validation rules.
- Applied deduplication using ROW_NUMBER and QUALIFY.
- Calculated order-level revenue.
- Created a Gold daily sales Dynamic Table.
- Aggregated daily revenue, order counts, units sold and average order value by store.
- Configured incremental Dynamic Table refreshes with a five-minute target lag.
- Performed Raw-to-Clean record count reconciliation.
- Inspected Dynamic Table refresh history.
- Created a standard Stream for Change Data Capture.
- Created a separate incremental target table.
- Implemented scheduled Task and MERGE logic for incremental inserts and updates.
- Prepared incremental processing, idempotency and monitoring tests.
- Explored pipeline suspension and compute cost-control practices.

## Pipeline Architecture

### Approach 1 – Declarative Pipeline

```text
RAW.ORDERS
     |
     v
CLEAN.ORDERS_CLEAN
     |
     | Type Conversion
     | Data Validation
     | Deduplication
     | Revenue Calculation
     |
     v
GOLD.DAILY_SALES
     |
     v
Business Reporting
```

Dynamic Tables automatically manage transformation dependencies and refreshes according to their configured target lag.

### Approach 2 – Procedural Pipeline

```text
RAW.ORDERS
     |
     v
RAW.ORDERS_STREAM
     |
     v
CLEAN.PROCESS_ORDERS_TASK
     |
     | MERGE
     | Insert New Orders
     | Update Existing Orders
     |
     v
CLEAN.ORDERS_INCREMENTAL
```

Streams identify source changes, Tasks automate execution and MERGE explicitly controls insert and update operations.

## Snowflake Objects

| Object | Type | Purpose |
|---|---|---|
| CLEAN.ORDERS_CLEAN | Dynamic Table | Validated and standardized orders |
| GOLD.DAILY_SALES | Dynamic Table | Daily business aggregations |
| RAW.ORDERS_STREAM | Standard Stream | Track source data changes |
| CLEAN.ORDERS_INCREMENTAL | Regular Table | Store incrementally processed orders |
| CLEAN.PROCESS_ORDERS_TASK | Scheduled Task | Execute incremental MERGE operations |

## Dynamic Table Configuration

| Configuration | Value |
|---|---|
| Warehouse | TRAINING_WH |
| Target Lag | 5 minutes |
| Refresh Mode | INCREMENTAL |
| Initialization | ON_CREATE |
| Clean Source | RAW.ORDERS |
| Gold Source | CLEAN.ORDERS_CLEAN |

Target lag represents the desired freshness of the Dynamic Table rather than a fixed execution interval.

## Data Quality Rules

The Clean layer applies the following validation and transformation rules:

- Order ID must not be null or empty.
- Order timestamp must be valid.
- Customer, product and store IDs must not be null or empty.
- Quantity must be greater than zero.
- Unit price must be non-negative.
- Updated timestamp must be valid.
- Duplicate order IDs are resolved by retaining the latest valid version.
- Revenue is calculated as quantity multiplied by unit price.
- Invalid numeric and timestamp values are handled using TRY conversion functions.

## Gold Business Metrics

| Metric | Description |
|---|---|
| SALES_DATE | Date extracted from order timestamp |
| STORE_ID | Store identifier |
| TOTAL_ORDERS | Number of orders per date and store |
| TOTAL_UNITS_SOLD | Total quantity sold |
| TOTAL_REVENUE | Total sales revenue |
| AVG_ORDER_VALUE | Average revenue per order |

## Raw-to-Clean Validation Results

| Metric | Result |
|---|---:|
| Raw records | 100,000 |
| Clean records | 100,000 |
| Removed records | 0 |
| Record retention | 100% |
| Reconciliation | PASS |

All 100,000 source records were retained by the Clean layer during the observed reconciliation.

## Dynamic Table Refresh Monitoring

| Metric | Observed Result |
|---|---|
| Total refresh history records | 52 |
| Successful refreshes | 52 |
| Failed refreshes | 0 |
| Refresh success rate | 100% |
| NO_DATA refresh actions | 50 |
| INCREMENTAL refresh actions | 2 |
| Automatic scheduled refreshes | Verified |

NO_DATA indicates that no source changes required transformation. It is a normal refresh outcome and does not indicate a pipeline failure.

## Change Data Capture

A standard Snowflake Stream was created to track source table changes.

| Configuration | Value |
|---|---|
| Stream Name | RAW.ORDERS_STREAM |
| Source Table | RAW.ORDERS |
| APPEND_ONLY | FALSE |
| SHOW_INITIAL_ROWS | FALSE |
| Change Tracking | Insert, update and delete events |

The incremental MERGE implementation processes inserted records and updated row versions.

Physical deletions and invalid updates are not propagated by the current MERGE implementation.

## Scheduled Task Configuration

| Configuration | Value |
|---|---|
| Task Name | CLEAN.PROCESS_ORDERS_TASK |
| Warehouse | TRAINING_WH |
| Schedule | Every 5 minutes |
| Execution Condition | SYSTEM$STREAM_HAS_DATA |
| Target | CLEAN.ORDERS_INCREMENTAL |
| Processing Method | MERGE |

The Task checks whether the Stream contains changes before executing the incremental transformation.

## MERGE Processing Logic

- Insert newly received orders into the target table.
- Update existing orders when the incoming version is sufficiently recent.
- Prevent older updates from overwriting newer records.
- Validate changed records before processing.
- Deduplicate incoming changes using ROW_NUMBER.
- Recalculate revenue after quantity or price changes.

## Incremental Testing

The test scenario uses a synthetic order named DAY8_TEST_001 to demonstrate incremental processing without permanently modifying the original dataset.

| Test | Expected Result |
|---|---|
| Insert new test order | Target record count increases to 100,001 |
| Initial quantity | 2 |
| Initial revenue | 2,000 |
| Update existing test order | Quantity changes to 4 |
| Updated revenue | 4,000 |
| Duplicate orders after rerun | 0 |
| Stream after processing | No pending changes |
| Final cleanup | Original 100,000 orders restored |

These are the expected test outcomes. Actual results should be confirmed against the execution evidence and Task History.

## Pipeline Monitoring

The following Snowflake capabilities were used or included in the monitoring exercises:

- SHOW DYNAMIC TABLES
- DYNAMIC_TABLE_REFRESH_HISTORY
- SHOW STREAMS
- SYSTEM$STREAM_HAS_DATA
- SHOW TASKS
- TASK_HISTORY
- Record count reconciliation
- Duplicate detection queries

## Dynamic Tables vs. Streams and Tasks

| Feature | Dynamic Tables | Streams and Tasks |
|---|---|---|
| Processing Pattern | Declarative | Procedural |
| Transformation | SQL query definition | Explicit SQL or MERGE |
| Scheduling | Target lag-based refresh | Scheduled or triggered execution |
| Change Processing | Snowflake-managed | Stream-based CDC |
| Dependency Management | Automatic | Developer-configured |
| Control | Simplified transformation management | Explicit processing control |
| Best Use Case | Clean and Gold transformations | Custom incremental processing and orchestration |

### Decision Rule

- Use Dynamic Tables when transformations can be expressed through declarative SQL and automatically maintained results are required.
- Use Streams and Tasks when custom MERGE behavior, explicit change processing or additional orchestration control is required.

## Error Handling and Troubleshooting

- Encountered a Stream name validation error while using SYSTEM$STREAM_HAS_DATA.
- Verified the Stream configuration and existence.
- Used fully qualified database, schema and Stream names.
- Successfully resolved the Stream validation issue without recreating the existing pipeline.

## Cost-Control Practices

- Reused the existing X-Small training warehouse.
- Maintained AUTO_SUSPEND and AUTO_RESUME settings.
- Used incremental processing to reduce unnecessary full dataset transformations.
- Configured Task execution conditions to avoid unnecessary processing.
- Reviewed Dynamic Table refresh and Task execution history.
- Included Task and Dynamic Table suspension commands for use after completing the practical exercises.

## Design Decisions

- Maintained separate RAW, CLEAN and GOLD processing layers.
- Used Dynamic Tables for automated declarative transformations.
- Used a separate regular table to demonstrate procedural incremental processing.
- Used a standard Stream to capture source changes.
- Used MERGE for explicit insert and update behavior.
- Used updated timestamps to protect newer records from outdated changes.
- Isolated incremental testing using a clearly identifiable synthetic order.
- Included cleanup and suspension commands to restore the dataset and control compute costs.

## Status

Day 8 pipeline implementation and Raw-to-Clean reconciliation completed.

Dynamic Table automatic refreshes and Stream availability were verified.

Final incremental test results, Task History and cleanup reconciliation should be confirmed against the execution evidence.

The Snowflake environment is prepared for Day 9 – Snowpark, Security, Performance and Cost.

---

# SQL Files

| File | Description |
|---|---|
| 01_setup.sql | Snowflake environment and RAW table setup |
| 02_ingestion.sql | CSV and JSON ingestion, reconciliation and error recovery |
| 03_Incremental_Pipelines.sql | Dynamic Tables, Streams, Tasks, MERGE, validation and cost control |

# Execution Order

1. Execute 01_setup.sql to create the training environment.
2. Execute the file format and stage creation sections of 02_ingestion.sql.
3. Upload the five source files to RETAIL_STAGE using Snowsight.
4. Execute the remaining ingestion and validation sections.
5. Verify the source-to-target reconciliation results.
6. Execute the Dynamic Table creation sections of 03_Incremental_Pipelines.sql.
7. Validate the Clean and Gold layers.
8. Create the Stream, incremental target table and scheduled Task.
9. Perform incremental insert, update and idempotency tests.
10. Review Dynamic Table refresh history and Task History.
11. Remove synthetic test data and verify final reconciliation.
12. Suspend unnecessary scheduled processing after testing.

---

# Training Progress

| Day | Topic | Status |
|---|---|---|
| Day 6 | Snowflake Fundamentals | Completed |
| Day 7 | Structured and Semi-Structured Data Loading | Completed |
| Day 8 | Incremental Snowflake Pipelines | Implemented – Final validation to be confirmed |
| Day 9 | Snowpark, Security, Performance and Cost | Upcoming |
| Day 10 | Capstone and Technical Presentation | Upcoming |
