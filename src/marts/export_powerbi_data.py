"""
FreshMart Enterprise Retail Data Warehouse
Phase 9: Export Validated Star Schema & Mart Tables for Power BI Desktop

Exports all Star Schema dimension/fact tables and pre-aggregated mart views
to ``dashboards/data/*.csv`` so Power BI Desktop can either connect directly
to PostgreSQL OR import the verified CSV model immediately.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.marts.build_marts import compute_mart_tables  # noqa: E402
from src.utils.config import get_database_config  # noqa: E402
from src.utils.db import create_db_engine, table_name  # noqa: E402
from src.utils.io_utils import ensure_dir, get_logger  # noqa: E402

POWERBI_DATA_DIR = PROJECT_ROOT / "dashboards" / "data"

DW_TABLES = [
    "dim_date",
    "dim_customer",
    "dim_product",
    "dim_store",
    "dim_channel",
    "dim_payment_method",
    "fact_sales",
    "fact_inventory",
    "fact_payments",
    "fact_returns",
]


def export_for_powerbi(engine: Engine, backend: str) -> dict[str, int]:
    logger = get_logger("freshmart.powerbi_export", "powerbi_export.log")
    ensure_dir(POWERBI_DATA_DIR)
    counts: dict[str, int] = {}

    for tbl in DW_TABLES:
        df = pd.read_sql(text(f"SELECT * FROM {table_name('dw', tbl, backend)}"), engine)
        out = POWERBI_DATA_DIR / f"{tbl}.csv"
        df.to_csv(out, index=False, encoding="utf-8")
        counts[tbl] = len(df)
        logger.info("Exported %-28s | rows=%6d", out.name, len(df))

    marts = compute_mart_tables(engine, backend)
    for name, df in marts.items():
        out = POWERBI_DATA_DIR / f"mart_{name}.csv"
        df.to_csv(out, index=False, encoding="utf-8")
        counts[f"mart_{name}"] = len(df)
        logger.info("Exported %-28s | rows=%6d", out.name, len(df))

    return counts


def main() -> int:
    cfg = get_database_config()
    engine = create_db_engine(cfg)
    export_for_powerbi(engine, cfg.backend)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
