"""
FreshMart Enterprise Retail Data Warehouse
Phase 3: CSV-to-Database Staging Loader

Loads all ten cleaned CSV files from ``data/processed/`` into the staging
layer with full batch lineage metadata:
- ``batch_id``
- ``source_file``
- ``ingested_at``
And logs every table load into ``staging.ingestion_log`` inside a transaction.
"""

from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.utils.config import get_database_config  # noqa: E402
from src.utils.db import create_db_engine, ensure_schemas, execute_sql_file, table_name  # noqa: E402
from src.utils.io_utils import PROCESSED_DATA_DIR, get_logger  # noqa: E402

DATASETS = [
    ("customers", "customers_clean.csv", "stg_customers", {"customer_id": "string", "phone": "string"}, ["date_of_birth", "signup_date"], []),
    ("customer_updates", "customer_updates_clean.csv", "stg_customer_updates", {"update_id": "string", "customer_id": "string"}, [], ["effective_timestamp"]),
    ("products", "products_clean.csv", "stg_products", {"product_id": "string"}, [], []),
    ("stores", "stores_clean.csv", "stg_stores", {"store_id": "string"}, ["opened_date"], []),
    ("orders", "orders_clean.csv", "stg_orders", {"order_id": "string", "customer_id": "string", "store_id": "string"}, [], ["order_timestamp"]),
    ("order_items", "order_items_clean.csv", "stg_order_items", {"order_item_id": "string", "order_id": "string", "product_id": "string"}, [], []),
    ("payments", "payments_clean.csv", "stg_payments", {"payment_id": "string", "order_id": "string"}, [], ["payment_timestamp"]),
    ("returns", "returns_clean.csv", "stg_returns", {"return_id": "string", "order_id": "string", "order_item_id": "string"}, ["return_date"], []),
    ("inventory_snapshots", "inventory_snapshots_clean.csv", "stg_inventory_snapshots", {"inventory_snapshot_id": "string", "store_id": "string", "product_id": "string"}, ["snapshot_date"], []),
    ("web_events", "web_events_clean.csv", "stg_web_events", {"event_id": "string", "session_id": "string", "customer_id": "string", "product_id": "string"}, [], ["event_timestamp"]),
]


def init_staging_schema(engine: Engine, backend: str) -> None:
    """Create staging tables (PostgreSQL runs DDL SQL; SQLite creates log table)."""
    ensure_schemas(engine, backend)
    if backend == "postgresql":
        execute_sql_file(engine, PROJECT_ROOT / "sql" / "staging" / "02_staging_tables.sql")
    else:
        log_tbl = table_name("staging", "ingestion_log", backend)
        with engine.begin() as conn:
            conn.execute(
                text(
                    f"""
                    CREATE TABLE IF NOT EXISTS {log_tbl} (
                        log_id INTEGER PRIMARY KEY AUTOINCREMENT,
                        batch_id TEXT NOT NULL,
                        dataset_name TEXT NOT NULL,
                        source_file TEXT NOT NULL,
                        row_count INTEGER NOT NULL,
                        status TEXT NOT NULL,
                        error_message TEXT,
                        ingested_at TEXT NOT NULL
                    )
                    """
                )
            )


def load_all_to_staging(
    engine: Engine,
    backend: str,
    *,
    batch_id: str | None = None,
    replace_existing: bool = True,
) -> dict[str, int]:
    """Load all 10 cleaned CSVs into staging tables with lineage metadata."""
    logger = get_logger("freshmart.staging_load", "staging_load.log")
    batch_id = batch_id or f"BATCH_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    ingested_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    init_staging_schema(engine, backend)
    log_tbl = table_name("staging", "ingestion_log", backend)
    counts: dict[str, int] = {}

    for dataset_name, filename, stg_name, dtypes, date_cols, ts_cols in DATASETS:
        csv_path = PROCESSED_DATA_DIR / filename
        if not csv_path.exists():
            raise FileNotFoundError(f"Processed CSV missing: {csv_path}. Run Phase 2 first.")

        df = pd.read_csv(csv_path, dtype=dtypes, encoding="utf-8")
        df["batch_id"] = batch_id
        df["source_file"] = filename
        df["ingested_at"] = pd.Timestamp(ingested_at) if backend == "postgresql" else ingested_at

        # PostgreSQL + psycopg v3 strictly requires typed date/timestamp objects
        # (strings are bound as ::VARCHAR and rejected for DATE/TIMESTAMP columns).
        if backend == "postgresql":
            for col in date_cols:
                if col in df.columns:
                    df[col] = pd.to_datetime(df[col], errors="coerce").dt.date
            for col in ts_cols:
                if col in df.columns:
                    df[col] = pd.to_datetime(df[col], errors="coerce")

        full_tbl = table_name("staging", stg_name, backend)

        try:
            with engine.begin() as conn:
                if backend == "postgresql":
                    if replace_existing:
                        conn.execute(text(f"TRUNCATE TABLE {full_tbl};"))
                    df.to_sql(
                        name=stg_name,
                        con=conn,
                        schema="staging",
                        if_exists="append",
                        index=False,
                        method="multi",
                        chunksize=1000,
                    )
                else:
                    df.to_sql(
                        name=full_tbl,
                        con=conn,
                        if_exists="replace" if replace_existing else "append",
                        index=False,
                        chunksize=2000,
                    )

                conn.execute(
                    text(
                        f"""
                        INSERT INTO {log_tbl}
                        (batch_id, dataset_name, source_file, row_count, status, error_message, ingested_at)
                        VALUES (:batch_id, :dataset_name, :source_file, :row_count, :status, NULL, :ingested_at)
                        """
                    ),
                    {
                        "batch_id": batch_id,
                        "dataset_name": dataset_name,
                        "source_file": filename,
                        "row_count": int(len(df)),
                        "status": "SUCCESS",
                        "ingested_at": pd.Timestamp(ingested_at).to_pydatetime() if backend == "postgresql" else ingested_at,
                    },
                )
            counts[stg_name] = int(len(df))
            logger.info("Loaded %-26s | batch=%s | rows=%6d", full_tbl, batch_id, len(df))
        except Exception as exc:
            logger.exception("Failed loading %s", full_tbl)
            with engine.begin() as conn:
                conn.execute(
                    text(
                        f"""
                        INSERT INTO {log_tbl}
                        (batch_id, dataset_name, source_file, row_count, status, error_message, ingested_at)
                        VALUES (:batch_id, :dataset_name, :source_file, 0, 'FAILED', :err, :ingested_at)
                        """
                    ),
                    {
                        "batch_id": batch_id,
                        "dataset_name": dataset_name,
                        "source_file": filename,
                        "err": str(exc),
                        "ingested_at": pd.Timestamp(ingested_at).to_pydatetime() if backend == "postgresql" else ingested_at,
                    },
                )
            raise

    logger.info("Staging load complete | tables=%d | total_rows=%s", len(counts), f"{sum(counts.values()):,}")
    return counts


def main() -> int:
    cfg = get_database_config()
    engine = create_db_engine(cfg)
    load_all_to_staging(engine, cfg.backend)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
