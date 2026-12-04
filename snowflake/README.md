# Snowflake – Data Engineering Training

## Overview

This repository documents my hands-on data engineering internship training using Snowflake, SQL, Snowpark Python and modern data pipeline techniques.

The objective is to recreate the retail data pipeline implemented in Databricks during Week 1 using Snowflake's native capabilities and to integrate both platforms in a final cross-platform capstone.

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

---

# Day 9 – Snowpark, Security, Performance and Cost

## Objective

Implement a Gold-layer transformation using Snowpark Python and apply Snowflake security, query performance analysis and warehouse cost optimization practices.

## Completed Tasks

- Established a Snowpark Python session using Snowflake Notebooks.
- Configured the existing TRAINING_WH warehouse and RETAIL_TRAINING database.
- Read cleaned orders from CLEAN.ORDERS_CLEAN using the Snowpark DataFrame API.
- Implemented store-level business aggregations using Python.
- Calculated total revenue, order counts and units sold by store.
- Saved the aggregated results to GOLD.STORE_SALES_SNOWPARK.
- Reconciled business metrics between the Clean and Gold layers.
- Created a custom analyst role named RETAIL_GOLD_ANALYST.
- Configured role-based access using USAGE and SELECT privileges.
- Tested authorized Gold access and unauthorized Raw operations.
- Applied the principle of least privilege.
- Analysed query execution using Snowflake Query Profile.
- Inspected execution operations, runtime, data scanned and cache usage.
- Verified warehouse size, cluster configuration, auto-suspend and auto-resume settings.
- Captured a second query execution profile for warehouse performance comparison.
- Prepared an operational review covering security, performance and cost.

## Snowpark Python Architecture

```text
CLEAN.ORDERS_CLEAN
         |
         v
Snowpark DataFrame
         |
         | Group by STORE_ID
         | SUM(REVENUE)
         | COUNT(ORDER_ID)
         | SUM(QUANTITY)
         |
         v
Aggregated Store Sales
         |
         | save_as_table()
         | Overwrite Mode
         |
         v
GOLD.STORE_SALES_SNOWPARK
         |
         v
Business Reporting
```

Snowpark allows developers to implement data transformations using Python while executing the underlying operations through Snowflake's native execution engine.

## Snowpark Implementation

### Step 1 – Establish Snowpark Session

```python
from snowflake.snowpark.context import get_active_session
from snowflake.snowpark.functions import col, sum, count

session = get_active_session()

session.use_warehouse("TRAINING_WH")
session.use_database("RETAIL_TRAINING")
session.use_schema("GOLD")
```

### Step 2 – Read Clean Data

```python
orders = session.table(
    "RETAIL_TRAINING.CLEAN.ORDERS_CLEAN"
)

orders.show(5)
```

### Step 3 – Perform Business Aggregation

```python
store_sales = orders.group_by("STORE_ID").agg(
    sum(col("REVENUE")).alias("TOTAL_REVENUE"),
    count(col("ORDER_ID")).alias("TOTAL_ORDERS"),
    sum(col("QUANTITY")).alias("TOTAL_UNITS")
)

store_sales.sort(col("TOTAL_REVENUE").desc()).show()
```

### Step 4 – Save Results to Gold

```python
store_sales.write.mode("overwrite").save_as_table(
    "RETAIL_TRAINING.GOLD.STORE_SALES_SNOWPARK"
)
```

Overwrite mode prevents duplicate summary records from being appended when the transformation is executed again.

The Snowpark output is a regular Snowflake table rather than a Dynamic Table. It must be refreshed by rerunning the transformation.

## Snowpark Key Concepts

| Concept | Description |
|---|---|
| Session | Connection to the Snowflake environment |
| DataFrame | Represents structured data and transformation logic |
| group_by() | Groups records using specified columns |
| agg() | Performs aggregate calculations |
| alias() | Assigns names to calculated columns |
| show() | Executes the query and displays results |
| save_as_table() | Executes the transformation and writes the output to a table |
| Lazy Evaluation | Defers transformation execution until an action is performed |

## Snowpark vs. PySpark

| Feature | PySpark | Snowpark |
|---|---|---|
| Platform | Databricks | Snowflake |
| Execution Engine | Apache Spark | Snowflake execution engine |
| Session | SparkSession | Snowpark Session |
| Data Processing | DataFrame API | DataFrame API |
| Lazy Evaluation | Supported | Supported |
| Table Storage | Delta tables in this project | Snowflake native tables |
| Primary Use | Distributed data processing | In-database data processing |

## Gold Business Metrics

| Column | Description |
|---|---|
| STORE_ID | Unique store identifier |
| TOTAL_REVENUE | Total sales revenue per store |
| TOTAL_ORDERS | Total number of orders per store |
| TOTAL_UNITS | Total quantity sold per store |

## Clean-to-Gold Reconciliation

| Metric | Clean Layer | Gold Layer | Status |
|---|---:|---:|---|
| Total stores | 10 | 10 | PASS |
| Total orders | 100,000 | 100,000 | PASS |
| Total units | 299,998 | 299,998 | PASS |
| Total revenue | 7,528,505,002.00 | 7,528,505,002.00 | PASS |

The transformation successfully reduced 100,000 individual order records into 10 store-level summary records while preserving the overall business totals.

## Highest Revenue-Generating Store

| Metric | Result |
|---|---|
| Store ID | S07 |
| Total revenue | 763,238,800.00 |
| Total orders | 10,027 |
| Total units sold | 30,200 |

## Security and Role-Based Access Control

Implemented Role-Based Access Control (RBAC) using a custom analyst role named RETAIL_GOLD_ANALYST.

The role was designed to provide read-only access to existing Gold business data without granting unnecessary permissions on Raw and Clean data.

### Security Architecture

```text
Training User
      |
      v
RETAIL_GOLD_ANALYST
      |
      | USAGE on Warehouse
      | USAGE on Database
      | USAGE on Gold Schema
      | SELECT on Gold Objects
      |
      v
GOLD Layer - Read Only

RAW Layer   - No Access Granted
CLEAN Layer - No Access Granted
```

## Role Privileges

| Privilege | Object | Purpose |
|---|---|---|
| USAGE | TRAINING_WH | Execute queries using the warehouse |
| USAGE | RETAIL_TRAINING | Access the database |
| USAGE | RETAIL_TRAINING.GOLD | Access the Gold schema |
| SELECT | Existing Gold tables | Read business-ready data |
| SELECT | Existing Gold Dynamic Tables | Read automatically maintained reports |

All five direct privileges were verified using SHOW GRANTS TO ROLE.

## Least-Privilege Security Testing

The analyst role was assigned to the training user, and secondary roles were disabled during permission testing.

| Security Test | Expected Result | Reported Result |
|---|---|---|
| Analyst role activation | Success | PASS |
| Gold SELECT | Allowed | PASS |
| Raw SELECT | Denied | PASS |
| Raw UPDATE | Denied | PASS |

The unauthorized UPDATE test used a condition of WHERE 1 = 0 to prevent source records from being modified.

The security exercise demonstrated the principle of least privilege by providing only the permissions necessary for business reporting.

## Query Profile and Performance Analysis

Snowflake Query Profile was used to understand the internal execution of the store-level aggregation query.

### Query Execution Flow

```text
TableScan
100,000 source records
         |
         v
Aggregate
GROUP BY, SUM and COUNT
         |
         v
Sort
ORDER BY TOTAL_REVENUE DESC
         |
         v
Result
10 aggregated records
```

## Query Performance Results

| Metric | Observed Result |
|---|---|
| Profile execution time | 508 ms |
| Input records | 100,000 |
| Output records | 10 |
| Data scanned | 1.09 MB |
| Partitions scanned | 1 |
| Data scanned from warehouse cache | 0% |
| Remote disk I/O | 33.3% |
| Initialization | 66.7% |
| Query insights | None detected |

The X-Small warehouse successfully processed the retail dataset and returned the aggregated business results in less than one second.

## Query Optimization Practices

- Selected only the columns required for business calculations.
- Used grouped aggregations to generate compact business-ready results.
- Reviewed query execution operations using Query Profile.
- Inspected the amount of data scanned and warehouse cache usage.
- Disabled persisted result caching during the warehouse comparison exercise.
- Avoided unnecessary warehouse scaling.

## Warehouse Configuration

| Configuration | Verified Value |
|---|---|
| Warehouse | TRAINING_WH |
| Warehouse Type | STANDARD |
| Warehouse Size | X-Small |
| Auto Suspend | 60 seconds |
| Auto Resume | Enabled |
| Minimum Cluster Count | 1 |
| Maximum Cluster Count | 1 |

AUTO_SUSPEND reduces unnecessary warehouse compute consumption by suspending idle resources.

AUTO_RESUME automatically starts the warehouse when new queries require compute resources.

## Warehouse Performance Comparison

A separate Small warehouse experiment was prepared to compare performance without modifying the existing training warehouse.

| Metric | X-Small | Second Test (Small pending confirmation) |
|---|---:|---:|
| Profile execution time | 508 ms | 508 ms |
| Input records | 100,000 | 100,000 |
| Output records | 10 | 10 |
| Data scanned | 1.09 MB | 1.09 MB |
| Data scanned from warehouse cache | 0% | 0% |
| Observed runtime improvement | - | 0% |

### Standard Gen1 Warehouse Credit Rates

| Warehouse Size | Credits per Hour |
|---|---:|
| X-Small | 1 |
| Small | 2 |
| Medium | 4 |
| Large | 8 |
| X-Large | 16 |

The second query profile showed no observed execution time improvement.

The warehouse name, size and generation for the second execution must be confirmed through Query Details before making a direct warehouse sizing comparison.

The credit rates are standard Gen1 reference values and do not represent measured credit consumption for the individual test executions.

Based on the verified X-Small execution, the existing warehouse provides sufficient performance for the current retail training workload.

## Cost Optimization Practices

- Reused the existing X-Small training warehouse.
- Verified automatic warehouse suspension and resumption.
- Maintained single-cluster warehouse configuration.
- Reviewed query runtime before considering warehouse scaling.
- Compared warehouse execution profiles.
- Avoided unnecessary changes to the existing pipeline warehouse.
- Included cleanup commands for temporary warehouse resources.
- Included commands to restore normal session caching behavior after testing.
- Identified the need to stop unused notebook compute services.
- Considered both query performance and compute credit consumption when selecting warehouse sizes.

## Snowflake Objects

| Object | Type | Purpose |
|---|---|---|
| CLEAN.ORDERS_CLEAN | Dynamic Table | Validated source orders |
| GOLD.DAILY_SALES | Dynamic Table | Daily business sales metrics |
| GOLD.STORE_SALES_SNOWPARK | Regular Table | Snowpark-generated store sales |
| RETAIL_GOLD_ANALYST | Account Role | Read-only access to existing Gold objects |
| TRAINING_WH | Virtual Warehouse | SQL and Snowpark execution |
| DAY9_SMALL_TEST_WH | Test Warehouse | Isolated warehouse comparison exercise |

## Design Decisions

- Used Snowpark Python to demonstrate programmatic data transformations.
- Reused the existing Clean layer instead of duplicating data cleaning logic.
- Created a separate Gold table to preserve the existing Dynamic Table pipeline.
- Used overwrite mode to prevent appending duplicate store summary records.
- Used role-based privileges rather than granting unnecessary administrative access.
- Granted SELECT privileges only on existing Gold business objects.
- Disabled secondary roles to isolate analyst permission testing.
- Used a non-mutating UPDATE statement to test unauthorized access safely.
- Retained the X-Small warehouse as the primary training compute resource.
- Separated the warehouse comparison exercise from the existing scheduled pipeline.

## Day 9 Validation Summary

| Validation | Result |
|---|---|
| Snowpark session connection | PASS |
| Clean layer data retrieval | PASS |
| Snowpark business aggregation | PASS |
| Gold table creation | PASS |
| Clean-to-Gold reconciliation | PASS |
| Total orders reconciled | 100,000 |
| Total stores reconciled | 10 |
| Total units reconciled | 299,998 |
| Total revenue reconciled | 7,528,505,002.00 |
| RBAC privilege configuration | PASS |
| Least-privilege testing | PASS - Reported |
| Query Profile analysis | Completed |
| Query execution time | 508 ms |
| Data scanned | 1.09 MB |
| Auto Suspend | 60 seconds |
| Auto Resume | Enabled |
| Warehouse cost-control verification | PASS |
| Second warehouse comparison | Warehouse confirmation pending |
| Operational review | Prepared |

## Operational Review

The Day 9 operational review covers three primary areas:

### Security

Implemented role-based access control and least-privilege permissions to protect source data while providing controlled access to business-ready Gold data.

### Performance

Reviewed Snowflake Query Profile and identified the main execution operations, runtime, data scanned and caching behavior.

### Cost

Verified warehouse auto-suspend, auto-resume and warehouse sizing configurations. Reviewed the relationship between compute capacity, query runtime and credit consumption.

## Key Concepts Learned

- Snowpark Python
- Snowpark DataFrames
- Lazy evaluation
- Business aggregations
- Data reconciliation
- Role-Based Access Control
- Least-privilege security
- USAGE and SELECT privileges
- Query Profile
- Query execution operations
- Warehouse data caching
- Persisted result caching
- Virtual warehouse sizing
- Credit consumption
- Compute cost optimization

## Status

Day 9 core practical exercises completed successfully.

The Snowpark business transformation, Clean-to-Gold reconciliation, RBAC configuration, permission testing, Query Profile analysis and warehouse cost-control verification were completed.

The Small warehouse identity and final compute cleanup remain to be confirmed against the execution evidence.

The operational review has been prepared for repository inclusion.

The Day 9 environment was reused for the Day 10 capstone. The remaining Day 9 warehouse comparison and cleanup checks are documented above.

---

# Day 10 – Capstone and Technical Presentation

## Objective

Integrate the concepts learned during the previous nine days into a retail data engineering capstone using Databricks and Snowflake, with a focus on data quality, incremental processing, business reporting, reconciliation, automation and governance.

## Completed Tasks

- Reviewed the existing Databricks and Snowflake retail pipelines.
- Integrated store reference data and enriched orders with customer, product and store information.
- Created Gold reports for store sales, product category sales and customer segment sales.
- Processed and validated nested JSON order events in Databricks, building on the Snowflake JSON ingestion exercises from Day 7.
- Loaded the same two incremental CSV files into Snowflake using COPY INTO.
- Used an append-only Stream and a persistent inbox to capture the incremental batch.
- Implemented data validation, reference checks, deduplication and quarantine handling.
- Merged five accepted incremental orders into the capstone target tables.
- Tested MERGE inserts, updates and repeat execution without duplicate orders.
- Investigated historical test-data differences between Databricks and Snowflake.
- Reconciled order counts and revenue using aligned input data.
- Configured and manually tested a Databricks Job and a Snowflake Task for downstream MERGE and Gold report refreshes.
- Inspected Auto Loader checkpoint records, execution history and access permissions.
- Configured a read-only Snowflake reporting role named CAPSTONE_GOLD_READER.
- Prepared capstone notebooks, SQL scripts, architecture documentation and cross-platform comparison results.

## Capstone Pipeline Architecture

```text
Historical Retail Data + Incremental CSV Files
                     |
                     v
           Bronze / RAW Ingestion
                     |
                     v
    Type Conversion + Data Quality Checks
             + Deduplication
                     |
          +----------+----------+
          |                     |
          v                     v
     Valid Records          Quarantine
          |                Rejected Records
          |                + Rejection Reasons
          v
   MERGE into Silver / CLEAN
          |
          v
   Customer + Product + Store Enrichment
          |
          v
       Gold Reports
          |
          +-- Store Sales
          +-- Product Category Sales
          +-- Customer Segment Sales
          |
          v
   Business Metric Reconciliation

Operational Controls:
- Databricks Lakeflow Jobs and Snowflake Tasks
- Checkpoints and Streams
- Execution History
- Role-Based Access Control
```

JSON order events are processed separately from the order sales fact data to avoid duplicating revenue through nested event joins.

## Incremental Processing and Data Quality

The same two incremental files contained ten incoming records.

| Metric | Databricks | Snowflake |
|---|---:|---:|
| Incoming records | 10 | 10 |
| Accepted records | 5 | 5 |
| Rejected records | 5 | 5 |
| Unexplained records | 0 | 0 |

### Quarantine Results

| Rejection Reason | Records |
|---|---:|
| Duplicate order | 1 |
| Missing product ID | 1 |
| Invalid order timestamp | 1 |
| Negative quantity | 1 |
| Unknown customer | 1 |
| **Total** | **5** |

Rejected records were retained with their rejection reasons for investigation rather than silently discarded.

## MERGE and Idempotency

- Inserted previously unseen order IDs into the capstone target.
- Configured updates to apply only when the incoming updated timestamp is newer.
- Verified that rerunning the same accepted batch did not introduce duplicate orders.
- Tested an existing-order update using isolated test tables on both platforms.
- Preserved the main capstone data during the isolated update tests.

| Isolated Update Test | Before | After |
|---|---:|---:|
| Quantity | 1 | 2 |
| Unit price | 39,999.00 | 39,999.00 |
| Revenue | 39,999.00 | 79,998.00 |

## Cross-Platform Reconciliation

The original historical order dataset contained 100,000 orders. Five valid incremental orders were added during the capstone.

### Actual Capstone Target Results

| Metric | Databricks | Snowflake |
|---|---:|---:|
| Total orders | 100,006 | 100,005 |
| Unique order IDs | 100,006 | 100,005 |
| Duplicate order IDs | 0 | 0 |
| Total revenue | 7,528,930,990.00 | 7,528,904,992.00 |

The initial difference of one order and 25,998.00 in revenue was traced to two earlier Databricks training changes:

- One additional test order contributed 12,999.00 in revenue.
- A quantity update to an existing historical order contributed another 12,999.00.

A read-only reconciliation query excluded the additional test order and used the original Bronze quantity and price for historical orders. No historical training data was deleted or overwritten to force a match.

### Results After Aligning Historical Inputs

| Metric | Databricks | Snowflake | Status |
|---|---:|---:|---|
| Total orders | 100,005 | 100,005 | PASS |
| Unique order IDs | 100,005 | 100,005 | PASS |
| Total revenue | 7,528,904,992.00 | 7,528,904,992.00 | PASS |

These results demonstrate aggregate consistency on equivalent inputs, not full row-by-row equality between the physical target tables.

## Gold Business Reports

| Report | Business Purpose |
|---|---|
| CAPSTONE_STORE_SALES | Analyse daily sales by store and region |
| CAPSTONE_CATEGORY_SALES | Analyse daily sales by product category |
| CAPSTONE_SEGMENT_SALES | Analyse customer segments, orders, revenue and average order value |

The Snowflake Gold reports were reconciled against the Clean layer, with total revenue of 7,528,904,992.00 in each report.

## Snowflake Capstone Objects

All objects below are in the RETAIL_TRAINING database unless otherwise indicated.

| Object | Type | Purpose |
|---|---|---|
| RAW.CAPSTONE_ORDERS_BATCH | Table | Store incoming CSV records and source metadata |
| RAW.CAPSTONE_BATCH_STREAM | Append-only Stream | Capture new incoming records |
| RAW.CAPSTONE_BATCH_INBOX | Table | Persist captured incremental records |
| CLEAN.CAPSTONE_BATCH_VALIDATED | View | Validate, type-cast and deduplicate incoming records |
| CLEAN.CAPSTONE_QUARANTINE | Table | Retain rejected records and rejection reasons |
| CLEAN.CAPSTONE_ORDERS_CLEAN | Table | Store historical and accepted incremental orders |
| CLEAN.ORDERS_CAPSTONE_ENRICHED | View | Combine clean orders with reference data |
| GOLD.CAPSTONE_STORE_SALES | Table | Store and region reporting |
| GOLD.CAPSTONE_CATEGORY_SALES | Table | Product category reporting |
| GOLD.CAPSTONE_SEGMENT_SALES | Table | Customer segment reporting |
| CLEAN.CAPSTONE_MERGE_TEST | Test Table | Isolated update testing |
| CLEAN.CAPSTONE_REFRESH_TASK | Task | Execute accepted-order MERGE and Gold refreshes |
| CAPSTONE_GOLD_READER | Account Role | Read-only access to capstone Gold reports |

## Automation and Monitoring

| Validation | Observed Result |
|---|---|
| Databricks capstone Job | Succeeded on manual trigger |
| Snowflake capstone Task | Succeeded on manual trigger |
| Databricks Auto Loader checkpoint | Two incremental source files recorded |
| Databricks Delta transaction history | Inspected |
| Existing Snowflake Task history | Inspected |

The new capstone Job and Task automate downstream MERGE operations and Gold refreshes from previously validated data. Upstream ingestion and quarantine processing are not included in these scheduled definitions.

## Governance and Least Privilege

Databricks Gold access was inspected and SELECT access for the gold_readers group was verified.

The Snowflake CAPSTONE_GOLD_READER role was configured with the following six direct privileges:

| Privilege | Resource |
|---|---|
| USAGE | TRAINING_WH |
| USAGE | RETAIL_TRAINING |
| USAGE | RETAIL_TRAINING.GOLD |
| SELECT | GOLD.CAPSTONE_STORE_SALES |
| SELECT | GOLD.CAPSTONE_CATEGORY_SALES |
| SELECT | GOLD.CAPSTONE_SEGMENT_SALES |

All six grants were verified. The new capstone role was not assigned to a user or tested in a separate user session during this exercise.

## Cross-Platform Technology Comparison

| Capability | Databricks | Snowflake |
|---|---|---|
| Data architecture | Bronze, Silver, Gold | RAW, CLEAN, GOLD |
| File ingestion | Auto Loader and file readers | Internal stage and COPY INTO |
| Storage | Delta Lake tables | Native Snowflake tables |
| Incremental processing | Auto Loader checkpoints and MERGE | Streams and MERGE |
| Semi-structured processing | JSON parsing and EXPLODE | VARIANT and LATERAL FLATTEN |
| Data quality | SQL validation and quarantine | SQL validation and quarantine |
| Orchestration | Lakeflow Jobs | Tasks |
| Governance | Unity Catalog | Role-Based Access Control |
| Monitoring | Job history and Delta history | Task History and Query History |

## Design Decisions

- Reused existing training data and reference tables instead of rebuilding all earlier pipelines.
- Used separate capstone tables and isolated MERGE test tables to protect existing training work.
- Retained rejected records and source metadata to support investigation.
- Used timestamp-based MERGE logic and duplicate checks to improve repeatability.
- Compared aligned historical inputs instead of modifying the original data to force matching totals.
- Used separate reporting roles and avoided granting unnecessary data modification privileges.

## Limitations and Future Improvements

- Extend automation to include new file ingestion, validation and quarantine processing.
- Verify recurring scheduled triggers and checkpoint replay with new incoming files.
- Refine cumulative inbox deduplication into batch-aware processing for subsequent updates.
- Persist reconciliation and processing metrics for each pipeline run in an audit table.
- Perform full row-level cross-platform reconciliation and additional late-arriving update tests.
- Test access using an assigned CAPSTONE_GOLD_READER user.
- Pause unused schedules and compute resources after testing.

## Status

Day 10 core capstone implementation, aggregate reconciliation, downstream automation tests and governance configuration completed. The architecture and cross-platform comparison documents have been prepared for repository inclusion and technical presentation.

The implementation is a training demonstration, with the production-level improvements listed above remaining open.

---

# Complete Snowflake Pipeline Architecture

```text
CSV and JSON Source Files
           |
           v
      RETAIL_STAGE
           |
           | File Formats
           | COPY INTO
           v
        RAW Layer
           |
           | Type Conversion
           | Data Validation
           | Deduplication
           v
       CLEAN Layer
           |
           +--------------------------+
           |                          |
           v                          v
    Dynamic Tables              Snowpark Python
           |                          |
           v                          v
    GOLD.DAILY_SALES       GOLD.STORE_SALES_SNOWPARK
           |                          |
           +------------+-------------+
                        |
                        v
                Business Reporting
                        |
                        v
              Role-Based Access Control

Additional Incremental Pipeline:

RAW.ORDERS
     |
     v
RAW.ORDERS_STREAM
     |
     v
CLEAN.PROCESS_ORDERS_TASK
     |
     | MERGE
     v
CLEAN.ORDERS_INCREMENTAL

Additional Day 10 Capstone Pipeline:

Incremental CSV Files
     |
     v
RAW.CAPSTONE_ORDERS_BATCH
     |
     v
RAW.CAPSTONE_BATCH_STREAM
     |
     v
RAW.CAPSTONE_BATCH_INBOX
     |
     v
CLEAN.CAPSTONE_BATCH_VALIDATED
     |
     +-- Rejected --> CLEAN.CAPSTONE_QUARANTINE
     |
     +-- Accepted --> CLEAN.CAPSTONE_ORDERS_CLEAN
                              |
                              v
                   CLEAN.ORDERS_CAPSTONE_ENRICHED
                              |
                              v
                     Three Gold Capstone Reports

CLEAN.CAPSTONE_REFRESH_TASK:
  Accepted-order MERGE + Gold refresh

Operational Controls:

- Query History
- Query Profile
- Dynamic Table Refresh History
- Task History
- Data Reconciliation
- Role-Based Access Control
- Warehouse Cost Optimization
```

---

# Project Files

| File | Description |
|---|---|
| 01_setup.sql | Snowflake environment and RAW table setup |
| 02_ingestion.sql | CSV and JSON ingestion, reconciliation and error recovery |
| 03_Incremental_Pipelines.sql | Dynamic Tables, Streams, Tasks, MERGE, validation and cost control |
| 04_Security_Performance_Cost.sql | Reconciliation, RBAC, security testing, performance analysis and warehouse cost controls |
| 04_Snowpark_Transformation.ipynb | Snowpark session, Clean data retrieval, business aggregation and Gold table creation |
| Day_09_Operational_Review.md | Operational review covering security, performance and cost |
| Day_10_Retail_Capstone_Databricks.ipynb | Main Databricks capstone implementation and validation |
| Day_10_Capstone_Automation.ipynb | Databricks downstream MERGE and Gold report refresh |
| Day_10_Capstone_Snowflake.sql | Snowflake capstone ingestion, validation, MERGE, reports and Task configuration |
| Architecture.md | Capstone architecture and data flow |
| Cross_Platform_Comparison.md | Cross-platform comparison and reconciliation results |
| Evidence/ | Selected practical execution and validation screenshots |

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
13. Connect the Snowpark Python notebook.
14. Execute 04_Snowpark_Transformation.ipynb to create the Gold store sales table.
15. Execute the environment and reconciliation sections of 04_Security_Performance_Cost.sql.
16. Create and configure the RETAIL_GOLD_ANALYST role.
17. Assign the analyst role to the designated training user.
18. Test authorized and unauthorized data access separately.
19. Restore the administrative role after security testing.
20. Execute the performance analysis query and inspect Query Profile.
21. Verify warehouse sizing and cost-control configurations.
22. If authorized, conduct the isolated Small warehouse comparison.
23. Confirm the comparison query details and remove the temporary test warehouse.
24. Restore the normal query result caching setting.
25. Stop unused notebook compute services.
26. Review the operational documentation and supporting evidence.
27. Open the Day 10 Databricks capstone notebook and inspect the existing training environment and source tables.
28. Run the capstone ingestion, enrichment, quality checks and MERGE sections in their documented order.
29. Upload the two incremental CSV files to the Snowflake stage and execute the corresponding capstone SQL sections in order, using the existing training environment.
30. Verify quarantine counts, MERGE behavior, Gold report totals and the aligned cross-platform reconciliation.
31. Configure and manually test the capstone Databricks Job and Snowflake Task.
32. Review checkpoint records, execution history and Gold access permissions.
33. Review the architecture, comparison report and evidence; suspend unnecessary schedules after testing.

The Day 10 scripts depend on the earlier training objects and the incremental source files. Review the notebook and SQL statements before execution, especially object creation, overwrite and test sections.

---

# Training Progress

| Day | Topic | Status |
|---|---|---|
| Day 6 | Snowflake Fundamentals | Completed |
| Day 7 | Structured and Semi-Structured Data Loading | Completed |
| Day 8 | Incremental Snowflake Pipelines | Implemented - Final validation to be confirmed |
| Day 9 | Snowpark, Security, Performance and Cost | Core exercises completed - Final comparison and cleanup confirmation pending |
| Day 10 | Capstone and Technical Presentation | Core implementation and validation completed; presentation prepared through documentation |

---

# Technologies and Concepts

- Snowflake
- Snowflake SQL
- Snowsight
- Snowpark Python
- Snowflake Notebooks
- Virtual Warehouses
- Internal Stages
- Named File Formats
- COPY INTO
- JSON and VARIANT
- LATERAL FLATTEN
- Dynamic Tables
- Streams
- Tasks
- MERGE
- Change Data Capture
- Incremental Processing
- Medallion Architecture
- Data Quality and Reconciliation
- Role-Based Access Control
- Query Profile and Performance Monitoring
- Warehouse Cost Optimization
- Databricks and Delta Lake
- Auto Loader Checkpoints
- Lakeflow Jobs
- Quarantine Handling
- Idempotent MERGE Operations
- Cross-Platform Reconciliation
- Git and GitHub

---

# Conclusion

This training repository demonstrates the implementation of a layered retail data engineering pipeline using Snowflake.

The project covers structured and semi-structured data ingestion, data cleaning, business transformations, incremental processing, pipeline automation, Snowpark Python, security, performance monitoring and compute cost optimization.

The practical exercises provide hands-on experience in developing reliable, secure and cost-aware data engineering solutions using Snowflake's native capabilities.

The final capstone extends the training to a cross-platform comparison with Databricks. It demonstrates data quality controls, incremental MERGE operations, aggregate reconciliation of 100,005 orders and 7,528,904,992.00 in revenue on aligned inputs, downstream automation and read-only reporting permissions.

The capstone is a practical training implementation rather than a fully production-ready pipeline. Remaining reliability, automation and audit improvements are documented in the Day 10 section.
