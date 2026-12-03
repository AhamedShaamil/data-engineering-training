# Day 9 – Snowpark, Security, Performance and Cost

## 1. Snowpark Python Implementation

Implemented a Gold-layer transformation using the Snowpark Python DataFrame API.

- Established a Snowpark session.
- Read cleaned orders from `CLEAN.ORDERS_CLEAN`.
- Aggregated revenue, order count and quantity by store.
- Saved the results to `GOLD.STORE_SALES_SNOWPARK`.
- Reconciled Clean and Gold business metrics.

### Reconciliation Results

| Metric | Clean | Gold |
|---|---:|---:|
| Total stores | 10 | 10 |
| Total orders | 100,000 | 100,000 |
| Total units | 299,998 | 299,998 |
| Total revenue | 7,528,505,002 | 7,528,505,002 |

All reconciliation metrics matched successfully.

## 2. Security and Governance

Implemented Role-Based Access Control (RBAC) using the custom `RETAIL_GOLD_ANALYST` role.

- Granted USAGE privileges on the training warehouse, database and Gold schema.
- Granted SELECT privileges on existing Gold tables and Dynamic Tables.
- Tested authorized Gold access and unauthorized Raw access.
- Applied the principle of least privilege.

| Security Test | Reported Result |
|---|---|
| Gold SELECT | Allowed |
| Raw SELECT | Denied |
| Raw UPDATE | Denied |

## 3. Query Performance Analysis

Reviewed the Snowflake Query Profile for the store sales aggregation.

| Metric | Result |
|---|---|
| Execution time | 508 ms |
| Input records | 100,000 |
| Output records | 10 |
| Bytes scanned | 1.09 MB |
| Partitions scanned | 1 |
| Warehouse data cache usage | 0% |
| Query insights | None detected |

Identified the main execution operations: TableScan, Aggregate, Sort and Result.

## 4. Warehouse and Cost Optimization

Verified the existing training warehouse configuration.

| Configuration | Value |
|---|---|
| Warehouse | TRAINING_WH |
| Size | X-Small |
| Auto Suspend | 60 seconds |
| Auto Resume | Enabled |
| Minimum clusters | 1 |
| Maximum clusters | 1 |

### Warehouse Comparison

| Warehouse | Observed execution time | Standard Gen1 credits/hour |
|---|---:|---:|
| X-Small | 508 ms | 1 |
| Small (pending warehouse confirmation) | 508 ms | 2 |

The observed execution times showed no performance improvement. X-Small is sufficient for the current training workload.

Cost control practices include automatic suspension, appropriate warehouse sizing, avoiding unnecessary compute usage and stopping unused notebook services.

## 5. Conclusion

Successfully implemented a Snowpark business transformation, configured role-based security, validated business metrics and analysed query performance.

The exercise demonstrated the importance of balancing pipeline correctness, security, performance and operational cost in Snowflake.