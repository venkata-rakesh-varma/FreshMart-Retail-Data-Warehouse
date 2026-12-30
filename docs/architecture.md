# FreshMart Enterprise Retail Data Warehouse — System Architecture

## End-to-End Architecture Diagram

```mermaid
flowchart TD
    A["Source Layer: 10 Immutable CSVs (data/raw/)"] --> B["Phase 1: Profiling (src/profiling/profile_raw_data.py)"]
    A --> C["Phase 2: Cleaning & Standardization (src/transformations/clean_raw_data.py)"]
    C --> D["data/processed/*_clean.csv (179,927 rows)"]
    C --> E["data/rejected/*_rejected.csv (rejection_reason + audit)"]
    D --> F["Phase 3: Staging Layer (staging.stg_* + ingestion_log)"]
    F --> G["Phase 4: DQ Framework (dq.dq_check_results + rejected_records)"]
    G --> H["Phase 5-7: Enterprise Star Schema (dw.dim_* & dw.fact_*)"]
    H --> I["Phase 8: Data Marts (marts.vw_sales_* & marts.vw_inventory_*)"]
    I --> J["Phase 9: Power BI Desktop (4 Pages + DAX Measures)"]
```

## Layer Separation & Responsibilities

| Layer | Location / Schema | Purpose | Mutability |
|---|---|---|---|
| **Raw Source** | `data/raw/*.csv` | Original source extracts | Immutable (read-only) |
| **Cleaned / Rejected** | `data/processed/`, `data/rejected/` | Standardized extracts & hard-rejected rows with reasons | Rebuilt per batch |
| **Staging** | PostgreSQL `staging` schema | Database landing tables + `batch_id`, `source_file`, `ingested_at` | Truncated/appended per batch |
| **Data Quality** | PostgreSQL `dq` schema | Automated rule audit history & rejected record payloads | Append-only audit log |
| **Data Warehouse** | PostgreSQL `dw` schema | Conformed Star Schema dimensions (SCD 1/2) & fact tables | Incremental & idempotent |
| **Data Marts** | PostgreSQL `marts` schema | Pre-joined business views preventing fan-out double counting | SQL views |
| **Presentation** | `dashboards/` (Power BI Desktop) | Interactive KPIs, trends, drill-downs | Connected via PG or CSV export |

## Staging Documentation
All 10 source files map 1:1 to `staging.stg_<dataset>` in [02_staging_tables.sql](file:///e:/dwe/sql/staging/02_staging_tables.sql). Every staging row carries:
- `batch_id`: unique batch identifier (e.g., `STG_BATCH_001`)
- `source_file`: originating filename (e.g., `orders_clean.csv`)
- `ingested_at`: load timestamp
- Plus `staging.ingestion_log` recording `row_count`, `status`, and any `error_message`.
