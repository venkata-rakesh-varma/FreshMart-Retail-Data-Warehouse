# FreshMart Enterprise Retail Data Warehouse

An end-to-end, portfolio-grade **Enterprise Retail Data Warehouse** built with Python, Pandas, PostgreSQL, SQLAlchemy, `psycopg`, `pytest`, and Power BI Desktop.

## Architecture
```text
Source CSVs (data/raw/ — 10 files, 179,927 rows, immutable)
    ↓  Phase 1: Profiling (docs/profiling_report.md)
    ↓  Phase 2: Cleaning & Standardization (data/processed/, data/rejected/)
    ↓  Phase 3: Staging Layer (staging.stg_* + batch lineage)
    ↓  Phase 4: Data Quality Framework (dq.dq_check_results + rejected_records)
    ↓  Phase 5-7: Star Schema DW + Incremental Loads + SCD Type 1 & Type 2
    ↓  Phase 8: Sales & Inventory Data Marts (marts.vw_*)
    ↓  Phase 9: Power BI Desktop Dashboards (4 pages + DAX)
    ↓  Phase 10: Automated QA (pytest — 16/16 passing)
```

## Key Verified Metrics
| Metric | Verified Value |
|---|---|
| Source / Clean / Staged Rows | **179,927** (0 rejected, 0 PK/FK failures) |
| Completed Orders / Cancelled Orders | **9,590** / **410** |
| Gross Revenue | **373,680,418.85** |
| Total Discounts | **17,942,715.27** |
| Net Order Revenue (excl. cancelled) | **355,737,703.58** (`In-Store`: 204.55M \| `Online`: 151.19M) |
| Refunds (`fact_returns`, 592 events) | **4,926,413.98** (1,231 units) |
| Net Revenue After Returns | **350,811,289.60** |
| Gross Margin | **111,497,243.62** (**31.34%**) |
| Average Order Value (AOV) | **37,094.65** |
| SCD Type 2 `dim_customer` Rows | **3,100** (2,500 current + 600 historical city moves) |
| Latest Inventory (`2026-12-31`) | **538,619** units \| **361** low-stock SKUs (**42** out-of-stock) |
| Financial Reconciliation Diff | **0.00** (`370,379,765.13` across staging, `fact_sales`, `fact_payments`) |

## Quick Start (PostgreSQL)
```powershell
# 1. Activate virtual environment (dependencies pre-installed)
E:\dwe\.venv\Scripts\Activate.ps1

# 2. Configure PostgreSQL credentials (never commit .env!)
Copy-Item config\config.example .env
# Edit .env with your local DB_HOST, DB_PORT, DB_NAME=freshmart_dw, DB_USER, DB_PASSWORD

# 3. Create the database in PostgreSQL (once)
psql -U postgres -c "CREATE DATABASE freshmart_dw;"
psql -U postgres -d freshmart_dw -f sql\staging\01_create_schemas.sql

# 4. Run the complete end-to-end pipeline
python src\run_pipeline.py

# 5. Run automated tests
pytest tests -v
```

## Offline Local Verification (Zero Credentials)
```powershell
$env:DATABASE_URL="sqlite:///E:/dwe/data/processed/freshmart_dw_local.db"
E:\dwe\.venv\Scripts\python.exe src\run_pipeline.py
E:\dwe\.venv\Scripts\python.exe -m pytest tests -v
```

## Project Documentation Index
- [Business Requirements](docs/business_requirements.md)
- [System Architecture](docs/architecture.md)
- [Phase 1 Profiling Report](docs/profiling_report.md)
- [Phase 2 Cleaning Report](docs/cleaning_report.md)
- [Phase 4 Data Quality Report](docs/data_quality_report.md)
- [Star Schema Design](docs/star_schema_design.md)
- [Warehouse Data Dictionary](docs/warehouse_data_dictionary.md)
- [ETL & SCD Documentation](docs/etl_and_scd_documentation.md)
- [SQL Analytical Queries](sql/marts/03_analytical_queries.sql)
- [Power BI Build Guide](dashboards/POWER_BI_BUILD_GUIDE.md) & [DAX Measures](dashboards/freshmart_dax_measures.dax)
- [Phase 10 Test Results](docs/test_results.md)
- [Phase 11 Modern Data Architecture](docs/modern_data_architecture.md)
- [Known Limitations & Assumptions](docs/known_limitations_and_assumptions.md)
