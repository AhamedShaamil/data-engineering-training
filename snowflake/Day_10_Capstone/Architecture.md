# Day 10 – Retail Data Engineering Capstone Architecture

## Objective

Integrate the retail data engineering concepts developed during the training into equivalent Databricks and Snowflake implementations, including ingestion, validation, enrichment, business reporting, incremental processing and operational controls.

## Databricks Architecture

```mermaid
flowchart TD
    A[Historical orders CSV] --> B[Bronze orders]
    B --> C[Original Silver orders]
    D[Incremental CSV files] --> E[Auto Loader]
    E -. Processing state .-> F[Checkpoint]
    E --> G[Bronze incremental orders]
    G --> H[Validation and deduplication]
    H -->|Accepted| I[Silver incremental clean orders]
    H -->|Rejected| J[Quarantine]
    C --> K[Consolidated Silver orders]
    I -->|MERGE| K
    L[Customer, product and store references] --> M[Enriched Silver view]
    K --> M
    M --> N[Gold store sales]
    M --> O[Gold category sales]
    M --> P[Gold segment sales]
    Q[JSON order events] --> R[Bronze nested events]
    R -->|EXPLODE| S[Silver flattened events]
    T[Lakeflow Job] -. Runs MERGE and report refresh .-> K
```

- **Bronze:** Preserves source data before business validation.
- **Silver:** Converts data types, validates and deduplicates orders, combines historical and incremental records, and enriches them with reference attributes.
- **Gold:** Produces daily store and region sales, daily product category sales, and customer segment metrics including average order value.
- **Incremental processing:** Auto Loader and checkpoint tracking were developed earlier; the capstone reuses the cleaned incremental dataset and applies Delta MERGE.
- **Semi-structured data:** JSON events are stored as nested records and flattened separately from the sales facts to avoid multiplying revenue.
- **Operations:** Delta transaction history, a manually triggered successful Lakeflow Job run, and Gold schema SELECT grants for `gold_readers`.

## Snowflake Architecture

```mermaid
flowchart TD
    A[Historical orders CSV] --> B[RAW orders]
    B --> C[Existing CLEAN incremental target]
    D[Incremental CSV files] --> E[Internal stage]
    E -->|COPY INTO| F[RAW capstone batch]
    F --> G[Append-only Stream]
    G --> H[Durable processing inbox]
    H --> I[Validation and deduplication view]
    I -->|Rejected| J[Quarantine MERGE]
    I -->|Accepted MERGE| K[Consolidated CLEAN orders]
    C --> K
    L[Customer, product and store references] --> M[Enriched CLEAN view]
    K --> M
    M --> N[Gold store sales]
    M --> O[Gold category sales]
    M --> P[Gold segment sales]
    Q[Capstone refresh Task] -. Runs MERGE and report refresh .-> K
    R[JSON source] --> S[Existing RAW order events]
```

- **RAW:** Stores staged source records, including malformed business values, together with source filename and row number for the incremental batch.
- **CLEAN:** Uses safe type conversion, reference validation, deterministic ranking and MERGE to prepare orders.
- **Quarantine:** Stores rejected records with their original parsed values, rejection reasons, source metadata and processing timestamp.
- **GOLD:** Contains the three equivalent business reports.
- **Operations:** Stream consumption, Task history, a manually triggered successful capstone refresh Task, and the `CAPSTONE_GOLD_READER` role with reporting access.

## Operational Scope and Limitations

The capstone Job and Task automate downstream MERGE and Gold refresh operations. Successful manual triggers were demonstrated; recurring scheduled-trigger execution and fully automated upstream file ingestion, validation and quarantine were not demonstrated end to end. Databricks checkpoint state was inspected, but a fresh checkpoint replay test was not independently verified on Day 10. Snowflake read-only grants were configured, but access under an assigned reporting user was not tested. Snowflake JSON flattening was not separately revalidated in the Day 10 demonstration.

For a fresh Snowflake deployment, initialize `CLEAN.CAPSTONE_ORDERS_CLEAN` before creating the final enrichment view that depends on it. The exported worksheet reflects the interactive development sequence, not a clean-install deployment script.
