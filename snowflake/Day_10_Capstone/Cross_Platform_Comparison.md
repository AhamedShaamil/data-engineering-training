# Day 10 – Databricks and Snowflake Comparison

## Objective

Compare the retail pipeline implementations, validate incremental processing and explain discrepancies in business metrics using equivalent input data.

## Platform Comparison

| Area | Databricks | Snowflake |
|---|---|---|
| Architecture | Bronze, Silver, Gold | RAW, CLEAN, GOLD |
| File ingestion | Volumes, Auto Loader, read_files | Internal stage, COPY INTO |
| Incremental tracking | Auto Loader checkpoint | Stream |
| Transformations | SQL / PySpark | SQL / Snowpark |
| Nested data | ARRAY and STRUCT; EXPLODE | VARIANT; FLATTEN is the corresponding function |
| Upsert | Delta MERGE | Snowflake MERGE |
| Orchestration | Lakeflow Jobs | Tasks |
| Monitoring | Delta history and job runs | Task history |
| Governance | Unity Catalog privileges | Role-based access control |

## Incremental Batch Validation

| Metric | Databricks | Snowflake |
|---|---:|---:|
| Incoming records | 10 | 10 |
| Accepted orders | 5 | 5 |
| Quarantined records | 5 | 5 |
| Duplicate orders in consolidated target | 0 | 0 |
| Additional revenue | 399,990.00 | 399,990.00 |

Both platforms identified the same five rejection categories: duplicate order ID, missing product ID, invalid date, invalid quantity and unknown customer. Each category occurred once in the test batch.

The INSERT and newer-record UPDATE conditions were demonstrated on both platforms, with UPDATE tested in isolated tables. Databricks MERGE replay affected zero rows. Snowflake rerun checks were reported successful by the trainee.

## Initial Consolidated Results

| Metric | Databricks | Snowflake |
|---|---:|---:|
| Historical orders | 100,001 | 100,000 |
| Consolidated orders | 100,006 | 100,005 |
| Consolidated revenue | 7,528,930,990.00 | 7,528,904,992.00 |

## Root Cause Analysis

The initial difference was one order and 25,998.00 in revenue. Comparing Databricks Bronze and Silver data revealed:

1. An additional test order (`O_DAY2_TEST_001`) contributing 12,999.00 in revenue.
2. An existing order quantity change from 2 to 3 at a unit price of 12,999.00, contributing another 12,999.00.

The two changes account for the entire aggregate revenue difference. No stored records were deleted or modified to force a match. A read-only comparison excluded the test order and used original Bronze quantity and price values for historical records while retaining the accepted incremental orders.

## Final Aggregate Reconciliation

| Metric | Databricks (aligned inputs) | Snowflake | Difference |
|---|---:|---:|---:|
| Order count | 100,005 | 100,005 | 0 |
| Unique order count | 100,005 | 100,005 | 0 |
| Total revenue | 7,528,904,992.00 | 7,528,904,992.00 | 0.00 |

**Result:** Aggregate reconciliation passed on aligned inputs. This is not a claim of full row-by-row equality or identical stored datasets.

## Operational Verification

| Check | Result |
|---|---|
| Databricks capstone Job | Succeeded; 55 seconds, manually triggered |
| Snowflake capstone Task | Succeeded; approximately 4.5 seconds from scheduled time to completion for the manual trigger |
| Databricks checkpoint | Two source file entries observed |
| Databricks governance | Gold SELECT grant observed for `gold_readers` |
| Snowflake governance | Three USAGE and three SELECT grants configured for `CAPSTONE_GOLD_READER` |

## Conclusion and Remaining Limitations

Both implementations demonstrated consistent incremental batch outcomes, matching aggregate metrics on equivalent inputs, and successful downstream automation runs. The core retail pipeline concepts are transferable between the two platforms even though their ingestion, change tracking and orchestration mechanisms differ.

Remaining work for a production deployment includes fully automated upstream processing, recurring scheduled-trigger verification, independent Databricks checkpoint replay testing, persistent per-run audit reconciliation, role access testing with an assigned user, and more comprehensive row-level and group-level cross-platform comparisons. Snowflake JSON flattening was not independently revalidated as part of the Day 10 capstone.
