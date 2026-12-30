"""
FreshMart Enterprise Retail Data Warehouse
End-to-End Pipeline Orchestrator

Runs the full local batch data warehouse lifecycle:
  Phase 1: Raw data profiling
  Phase 2: Cleaning & standardization
  Phase 3: Staging ingestion
  Phase 4: Staging data-quality validation
  Phase 5-7: Star Schema DDL + Full Load + 2 Incremental Runs + SCD2 + Idempotency
  Phase 8: Sales & Inventory Data Marts
  Phase 9: Power BI data export

Usage:
  # PostgreSQL (requires .env with DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD)
  python src/run_pipeline.py

  # Offline local relational verification via SQLite (zero credentials needed)
  $env:DATABASE_URL="sqlite:///E:/dwe/data/processed/freshmart_dw_local.db"
  python src/run_pipeline.py
"""

from __future__ import annotations

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.ingestion.load_staging import load_all_to_staging  # noqa: E402
from src.marts.build_marts import compute_mart_tables, create_postgres_marts  # noqa: E402
from src.marts.export_powerbi_data import export_for_powerbi  # noqa: E402
from src.profiling.profile_raw_data import main as run_profiling  # noqa: E402
from src.staging.validate_staging import run_staging_dq_checks  # noqa: E402
from src.transformations.clean_raw_data import main as run_cleaning  # noqa: E402
from src.utils.config import get_database_config  # noqa: E402
from src.utils.db import create_db_engine, test_connection  # noqa: E402
from src.utils.io_utils import get_logger  # noqa: E402
from src.warehouse.etl_warehouse import run_full_and_incremental_demo  # noqa: E402


def main() -> int:
    logger = get_logger("freshmart.pipeline", "pipeline.log")
    cfg = get_database_config()
    logger.info("FreshMart End-to-End Pipeline | backend=%s", cfg.backend)

    # Phase 1 & 2 (file layers)
    run_profiling()
    run_cleaning()

    # Verify DB connectivity before Phases 3-9
    engine = create_db_engine(cfg)
    ok, msg = test_connection(engine)
    if not ok:
        logger.error("Database connection failed (%s): %s", cfg.backend, msg)
        logger.error("Create a .env file from config/config.example (or set DATABASE_URL for SQLite verification).")
        return 1

    # Phase 3: Staging Load
    load_all_to_staging(engine, cfg.backend, batch_id="STG_BATCH_001")

    # Phase 4: Staging DQ Checks
    dq_results = run_staging_dq_checks(engine, cfg.backend, batch_id="DQ_BATCH_001")
    hard_fails = sum(1 for r in dq_results if r["status"] == "FAIL")
    if hard_fails > 0:
        logger.error("Aborting warehouse ETL due to %d hard DQ failures.", hard_fails)
        return 2

    # Phase 5-7: Star Schema + Full & 2 Incremental ETL Runs + SCD2 + Idempotency
    etl_metrics = run_full_and_incremental_demo(engine, cfg.backend)
    logger.info("Idempotency check | run4 SCD2=%d | run4 sales=%d",
                etl_metrics["run4_idempotency_scd2_inserted"],
                etl_metrics["run4_idempotency_sales_inserted"])

    # Phase 8: Marts
    create_postgres_marts(engine, cfg.backend)
    marts = compute_mart_tables(engine, cfg.backend)
    logger.info("Computed %d analytical mart datasets.", len(marts))

    # Phase 9: Export for Power BI Desktop
    export_for_powerbi(engine, cfg.backend)

    logger.info("ALL PIPELINE PHASES COMPLETED SUCCESSFULLY.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
