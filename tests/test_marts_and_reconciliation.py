"""
Phase 10 — Financial Reconciliation, Business-Rule & Data Mart Tests.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from sqlalchemy import create_engine, text

from src.marts.build_marts import compute_mart_tables

LOCAL_DB = Path(__file__).resolve().parents[1] / "data" / "processed" / "freshmart_dw_local.db"


@pytest.fixture(scope="module")
def engine():
    if not LOCAL_DB.exists():
        pytest.skip("Local SQLite DW database not built yet; run src/run_pipeline.py first.")
    eng = create_engine(f"sqlite:///{LOCAL_DB.as_posix()}", future=True)
    yield eng
    eng.dispose()


def test_staging_dw_financial_reconciliation(engine) -> None:
    with engine.connect() as conn:
        stg_net = round(float(conn.execute(text("SELECT SUM(net_line_amount) FROM staging__stg_order_items")).scalar()), 2)
        dw_net = round(float(conn.execute(text("SELECT SUM(net_amount) FROM dw__fact_sales")).scalar()), 2)
        pay_total = round(float(conn.execute(text("SELECT SUM(payment_amount) FROM dw__fact_payments")).scalar()), 2)

    assert stg_net == dw_net
    assert dw_net == pay_total


def test_dq_framework_zero_hard_failures(engine) -> None:
    with engine.connect() as conn:
        fails = conn.execute(text("SELECT COUNT(*) FROM dq__dq_check_results WHERE status = 'FAIL'")).scalar()
        warns = conn.execute(text("SELECT COUNT(*) FROM dq__dq_check_results WHERE status = 'WARNING'")).scalar()
    assert fails == 0
    assert warns == 3


def test_marts_match_dw_valid_sales_and_no_double_counting(engine) -> None:
    marts = compute_mart_tables(engine, "sqlite")
    with engine.connect() as conn:
        dw_valid_net = round(float(conn.execute(text("SELECT SUM(net_amount) FROM dw__fact_sales WHERE is_cancelled = 0")).scalar()), 2)
        dw_refunds = round(float(conn.execute(text("SELECT SUM(refund_amount) FROM dw__fact_returns")).scalar()), 2)

    monthly_net = round(float(marts["sales_monthly_trends"]["net_order_revenue"].sum()), 2)
    monthly_ref = round(float(marts["sales_monthly_trends"]["total_refunds"].sum()), 2)
    channel_net = round(float(marts["sales_channel_comparison"]["net_order_revenue"].sum()), 2)
    store_net = round(float(marts["sales_store_performance"]["net_order_revenue"].sum()), 2)
    cat_net = round(float(marts["sales_category_performance"]["net_order_revenue"].sum()), 2)

    assert monthly_net == dw_valid_net
    assert monthly_ref == dw_refunds
    assert channel_net == dw_valid_net
    assert store_net == dw_valid_net
    assert cat_net == dw_valid_net


def test_inventory_mart_grid_and_latest_snapshot(engine) -> None:
    marts = compute_mart_tables(engine, "sqlite")
    inv_monthly = marts["inventory_monthly_summary"]
    inv_store = marts["inventory_latest_by_store"]

    assert len(inv_monthly) == 24
    assert int(inv_monthly["sku_store_positions"].sum()) == 96000
    assert len(inv_store) == 20
    assert int(inv_store["product_count"].sum()) == 4000  # 20 stores x 200 products


def test_business_rule_no_negative_quantities_or_prices(engine) -> None:
    with engine.connect() as conn:
        assert conn.execute(text("SELECT COUNT(*) FROM dw__fact_sales WHERE quantity <= 0 OR unit_price <= 0 OR discount_amount < 0")).scalar() == 0
        assert conn.execute(text("SELECT COUNT(*) FROM dw__fact_inventory WHERE quantity_on_hand < 0 OR reorder_level < 0")).scalar() == 0
        assert conn.execute(text("SELECT COUNT(*) FROM dw__fact_returns WHERE return_quantity <= 0 OR refund_amount < 0")).scalar() == 0
