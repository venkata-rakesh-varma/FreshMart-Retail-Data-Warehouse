"""
Phase 10 — Integration Tests for Warehouse ETL, SCD Type 1 & Type 2,
Referential Integrity, Source-to-Stage Counts, and Idempotency.
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import create_engine, text

from src.warehouse.etl_warehouse import (
    apply_customer_scd1_update,
    apply_customer_scd2_updates,
)

LOCAL_DB = Path(__file__).resolve().parents[1] / "data" / "processed" / "freshmart_dw_local.db"


@pytest.fixture(scope="module")
def engine():
    if not LOCAL_DB.exists():
        pytest.skip("Local SQLite DW database not built yet; run src/run_pipeline.py first.")
    eng = create_engine(f"sqlite:///{LOCAL_DB.as_posix()}", future=True)
    yield eng
    eng.dispose()


def test_source_to_stage_row_counts(engine) -> None:
    expected = {
        "staging__stg_customers": 2500,
        "staging__stg_customer_updates": 600,
        "staging__stg_products": 200,
        "staging__stg_stores": 20,
        "staging__stg_orders": 10000,
        "staging__stg_order_items": 30015,
        "staging__stg_payments": 10000,
        "staging__stg_returns": 592,
        "staging__stg_inventory_snapshots": 96000,
        "staging__stg_web_events": 30000,
    }
    with engine.connect() as conn:
        for tbl, count in expected.items():
            actual = conn.execute(text(f"SELECT COUNT(*) FROM {tbl}")).scalar()
            assert actual == count, f"{tbl}: expected {count}, got {actual}"


def test_warehouse_no_null_or_duplicate_primary_keys(engine) -> None:
    pk_checks = [
        ("dw__dim_date", "date_key"),
        ("dw__dim_customer", "customer_key"),
        ("dw__dim_product", "product_key"),
        ("dw__dim_store", "store_key"),
        ("dw__dim_channel", "channel_key"),
        ("dw__dim_payment_method", "payment_method_key"),
        ("dw__fact_sales", "sales_key"),
        ("dw__fact_inventory", "inventory_key"),
        ("dw__fact_payments", "payment_key"),
        ("dw__fact_returns", "return_key"),
    ]
    with engine.connect() as conn:
        for tbl, pk in pk_checks:
            nulls = conn.execute(text(f"SELECT COUNT(*) FROM {tbl} WHERE {pk} IS NULL")).scalar()
            dups = conn.execute(
                text(f"SELECT COUNT(*) FROM (SELECT {pk} FROM {tbl} GROUP BY {pk} HAVING COUNT(*) > 1)")
            ).scalar()
            assert nulls == 0, f"{tbl}.{pk} has NULLs"
            assert dups == 0, f"{tbl}.{pk} has duplicates"


def test_warehouse_referential_integrity(engine) -> None:
    checks = [
        "SELECT COUNT(*) FROM dw__fact_sales f LEFT JOIN dw__dim_date d ON f.date_key = d.date_key WHERE d.date_key IS NULL",
        "SELECT COUNT(*) FROM dw__fact_sales f LEFT JOIN dw__dim_customer c ON f.customer_key = c.customer_key WHERE c.customer_key IS NULL",
        "SELECT COUNT(*) FROM dw__fact_sales f LEFT JOIN dw__dim_product p ON f.product_key = p.product_key WHERE p.product_key IS NULL",
        "SELECT COUNT(*) FROM dw__fact_sales f LEFT JOIN dw__dim_store s ON f.store_key = s.store_key WHERE s.store_key IS NULL",
        "SELECT COUNT(*) FROM dw__fact_sales f LEFT JOIN dw__dim_channel ch ON f.channel_key = ch.channel_key WHERE ch.channel_key IS NULL",
        "SELECT COUNT(*) FROM dw__fact_inventory i LEFT JOIN dw__dim_store s ON i.store_key = s.store_key WHERE s.store_key IS NULL",
        "SELECT COUNT(*) FROM dw__fact_inventory i LEFT JOIN dw__dim_product p ON i.product_key = p.product_key WHERE p.product_key IS NULL",
        "SELECT COUNT(*) FROM dw__fact_payments p LEFT JOIN dw__dim_payment_method pm ON p.payment_method_key = pm.payment_method_key WHERE pm.payment_method_key IS NULL",
        "SELECT COUNT(*) FROM dw__fact_returns r LEFT JOIN dw__dim_product p ON r.product_key = p.product_key WHERE p.product_key IS NULL",
    ]
    with engine.connect() as conn:
        for sql in checks:
            assert conn.execute(text(sql)).scalar() == 0, f"Orphan FK detected: {sql}"


def test_scd2_history_and_one_current_row_per_customer(engine) -> None:
    with engine.connect() as conn:
        total_rows = conn.execute(text("SELECT COUNT(*) FROM dw__dim_customer")).scalar()
        current_rows = conn.execute(text("SELECT COUNT(*) FROM dw__dim_customer WHERE is_current = 1")).scalar()
        hist_customers = conn.execute(
            text("SELECT COUNT(*) FROM (SELECT customer_id FROM dw__dim_customer GROUP BY customer_id HAVING COUNT(*) > 1)")
        ).scalar()
        bad_current = conn.execute(
            text("SELECT COUNT(*) FROM (SELECT customer_id FROM dw__dim_customer WHERE is_current = 1 GROUP BY customer_id HAVING COUNT(*) <> 1)")
        ).scalar()

    assert current_rows == 2500
    assert total_rows == 3100  # 2,500 baseline + 600 SCD Type 2 city change rows
    assert hist_customers == 600
    assert bad_current == 0


def test_scd2_idempotency_rerun_inserts_zero(engine) -> None:
    ins, _ = apply_customer_scd2_updates(engine, "sqlite", "TEST_IDEMPOTENCY")
    assert ins == 0


def test_scd1_overwrites_in_place_without_adding_row() -> None:
    eng = create_engine("sqlite:///:memory:", future=True)
    with eng.begin() as conn:
        conn.execute(text("""
            CREATE TABLE dw__etl_run_log (
                run_id INTEGER PRIMARY KEY AUTOINCREMENT, batch_id TEXT, pipeline_step TEXT,
                load_type TEXT, rows_extracted INT, rows_inserted INT, rows_updated INT,
                rows_skipped INT, status TEXT, message TEXT, started_at TEXT, finished_at TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE dw__dim_customer (
                customer_key INTEGER PRIMARY KEY AUTOINCREMENT, customer_id TEXT,
                loyalty_tier TEXT, email TEXT, phone TEXT, is_current INT
            )
        """))
        conn.execute(text("""
            INSERT INTO dw__dim_customer (customer_id, loyalty_tier, email, phone, is_current)
            VALUES ('C00001', 'Bronze', 'old@example.com', '9999999999', 1)
        """))
    upd = apply_customer_scd1_update(eng, "sqlite", "C00001", loyalty_tier="Platinum", email="new@example.com")
    assert upd == 1
    df = pd.read_sql(text("SELECT * FROM dw__dim_customer"), eng)
    assert len(df) == 1
    assert df.loc[0, "loyalty_tier"] == "Platinum"
    assert df.loc[0, "email"] == "new@example.com"
