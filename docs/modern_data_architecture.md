# Phase 11 — Modern Data Architecture Evolution Guide

This project implements a reliable, local-first **batch Enterprise Data Warehouse**. Below is how the concepts compare and how FreshMart could evolve at petabyte scale.

## 1. Core Architectural Comparisons

| Concept | Definition | Trade-offs / When to Use |
|---|---|---|
| **OLTP vs. OLAP** | OLTP optimizes fast row-level inserts/updates (FreshMart POS/web checkout). OLAP optimizes complex aggregations across millions of rows (our PostgreSQL Star Schema). | Never run heavy analytical `GROUP BY` queries directly against a production OLTP database. |
| **Data Warehouse vs. Data Lake** | DW stores structured, schema-on-write data (PostgreSQL). Data Lake stores raw structured + unstructured files (JSON logs, images, clickstreams) schema-on-read (S3/ADLS/GCS). | DW gives strong governance & fast BI; Data Lake gives cheap storage & ML flexibility. |
| **Lakehouse** | Combines lake storage cost with DW ACID transactions & time travel (Delta Lake, Apache Iceberg, Apache Hudi). | Best modern default for organizations needing both BI and ML on one copy of data. |
| **Batch vs. Streaming** | Batch runs on schedules (hourly/nightly — FreshMart today). Streaming processes events continuously in milliseconds (Kafka/Flink). | Batch is far simpler and cheaper; use streaming only when real-time action matters (fraud alerts, live stock-out triggers). |
| **Lambda Architecture** | Dual path: Batch layer (accurate historical views) + Speed layer (real-time approximate views) merged at Serving layer. | Low latency + accuracy, but high operational cost (maintaining two codebases). |
| **Kappa Architecture** | Single streaming log (e.g., Kafka) reprocessed for both real-time and historical backfills. | Simpler than Lambda (one codebase), but requires durable event retention and streaming expertise. |

## 2. Medallion Architecture Mapping (Bronze → Silver → Gold)

| Medallion Layer | FreshMart Equivalent Today | Cloud Lakehouse Evolution |
|---|---|---|
| **Bronze (Raw)** | `data/raw/*.csv` + `staging.stg_*` | Append-only object storage (Parquet/Delta) + Kafka CDC |
| **Silver (Cleaned / Conformed)** | `data/processed/*_clean.csv` + `dq.*` + `dw.*` | Cleansed Delta/Iceberg tables via dbt / Spark |
| **Gold (Business Aggregates)** | `marts.vw_sales_*` + `marts.vw_inventory_*` | Curated semantic layer feeding Power BI / ML features |

## 3. How FreshMart Could Evolve

```mermaid
flowchart LR
    subgraph Sources
        POS["Store POS (OLTP)"]
        WEB["Web Events Stream"]
        ERP["Inventory ERP"]
    end
    subgraph Bronze["Bronze Layer (Raw Lake)"]
        CDC["Debezium / CDC"]
        K["Kafka Topic"]
        B["Delta/Iceberg Raw"]
    end
    subgraph Silver["Silver Layer (Validated)"]
        S["Spark / dbt Transforms + DQ"]
    end
    subgraph Gold["Gold Layer (Serving)"]
        G["Star Schema & Feature Store"]
    end
    POS --> CDC --> B
    ERP --> CDC
    WEB --> K --> B
    B --> S --> G
    G --> BI["Power BI / Real-time Alerts"]
```

> **Mentor note:** We intentionally did **not** deploy Kafka, Spark, or cloud infrastructure for 180K rows — introducing distributed tooling without matching data volume adds complexity without real business value.
