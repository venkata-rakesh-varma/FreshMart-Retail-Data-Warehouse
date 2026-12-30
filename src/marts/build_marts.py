"""
FreshMart Enterprise Retail Data Warehouse
Phase 8: Data Mart Builder & Analytical Validation

In PostgreSQL: executes ``sql/marts/01_sales_mart.sql`` and
``sql/marts/02_inventory_mart.sql`` to create all analytical views.

In both PostgreSQL and SQLite: computes and returns validated KPI summaries
for reconciliation and Power BI export.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.utils.config import get_database_config  # noqa: E402
from src.utils.db import create_db_engine, execute_sql_file, table_name  # noqa: E402
from src.utils.io_utils import get_logger  # noqa: E402


def create_postgres_marts(engine: Engine, backend: str) -> None:
    if backend == "postgresql":
        execute_sql_file(engine, PROJECT_ROOT / "sql" / "marts" / "01_sales_mart.sql")
        execute_sql_file(engine, PROJECT_ROOT / "sql" / "marts" / "02_inventory_mart.sql")


def compute_mart_tables(engine: Engine, backend: str) -> dict[str, pd.DataFrame]:
    """Compute all Sales & Inventory Mart outputs using pure portable SQL/Pandas."""
    def t(tbl: str) -> str:
        return table_name("dw", tbl, backend)

    fact_sales = pd.read_sql(text(f"SELECT * FROM {t('fact_sales')}"), engine)
    fact_returns = pd.read_sql(text(f"SELECT * FROM {t('fact_returns')}"), engine)
    fact_inventory = pd.read_sql(text(f"SELECT * FROM {t('fact_inventory')}"), engine)
    dim_date = pd.read_sql(text(f"SELECT * FROM {t('dim_date')}"), engine)
    dim_product = pd.read_sql(text(f"SELECT * FROM {t('dim_product')}"), engine)
    dim_store = pd.read_sql(text(f"SELECT * FROM {t('dim_store')}"), engine)
    dim_customer = pd.read_sql(text(f"SELECT * FROM {t('dim_customer')}"), engine)
    dim_channel = pd.read_sql(text(f"SELECT * FROM {t('dim_channel')}"), engine)

    # Normalize booleans across Postgres/SQLite
    fact_sales["is_cancelled_bool"] = fact_sales["is_cancelled"].astype(bool)
    fact_inventory["is_low_stock_bool"] = fact_inventory["is_low_stock"].astype(bool)
    fact_inventory["is_out_of_stock_bool"] = fact_inventory["is_out_of_stock"].astype(bool)
    dim_customer["is_current_bool"] = dim_customer["is_current"].astype(bool)

    ret_by_item = (
        fact_returns.groupby("order_item_id", as_index=False)
        .agg(returned_qty=("return_quantity", "sum"), refund_amount=("refund_amount", "sum"))
    )

    fs = (
        fact_sales.merge(dim_date[["date_key", "year_number", "month_number", "year_month", "quarter_name"]], on="date_key", how="left")
        .merge(ret_by_item, on="order_item_id", how="left")
    )
    fs["returned_qty"] = fs["returned_qty"].fillna(0).astype(int)
    fs["refund_amount"] = fs["refund_amount"].fillna(0.0)
    fs_valid = fs[~fs["is_cancelled_bool"]].copy()

    # 1. Monthly sales trends
    monthly = (
        fs_valid.groupby(["year_number", "month_number", "year_month", "quarter_name"], as_index=False)
        .agg(
            total_orders=("order_id", "nunique"),
            units_sold=("quantity", "sum"),
            gross_revenue=("gross_amount", "sum"),
            total_discounts=("discount_amount", "sum"),
            net_order_revenue=("net_amount", "sum"),
            total_refunds=("refund_amount", "sum"),
            gross_margin=("gross_margin_amount", "sum"),
        )
        .sort_values("year_month")
    )
    monthly["net_revenue_after_returns"] = (monthly["net_order_revenue"] - monthly["total_refunds"]).round(2)
    monthly["average_order_value"] = (monthly["net_order_revenue"] / monthly["total_orders"]).round(2)
    for col in ["gross_revenue", "total_discounts", "net_order_revenue", "total_refunds", "gross_margin"]:
        monthly[col] = monthly[col].round(2)

    # 2. Product performance
    prod_perf = (
        fs_valid.merge(dim_product[["product_key", "product_id", "product_name", "category", "brand"]], on="product_key", how="left")
        .groupby(["product_id", "product_name", "category", "brand"], as_index=False)
        .agg(
            units_sold=("quantity", "sum"),
            units_returned=("returned_qty", "sum"),
            net_order_revenue=("net_amount", "sum"),
            total_refunds=("refund_amount", "sum"),
            gross_margin=("gross_margin_amount", "sum"),
        )
        .sort_values("net_order_revenue", ascending=False)
    )
    prod_perf["return_rate_pct"] = (prod_perf["units_returned"] * 100 / prod_perf["units_sold"].replace(0, pd.NA)).round(2)
    for col in ["net_order_revenue", "total_refunds", "gross_margin"]:
        prod_perf[col] = prod_perf[col].round(2)

    # 3. Category performance
    cat_perf = (
        prod_perf.groupby("category", as_index=False)
        .agg(
            units_sold=("units_sold", "sum"),
            units_returned=("units_returned", "sum"),
            net_order_revenue=("net_order_revenue", "sum"),
            total_refunds=("total_refunds", "sum"),
            gross_margin=("gross_margin", "sum"),
        )
        .sort_values("net_order_revenue", ascending=False)
    )
    cat_perf["margin_pct"] = (cat_perf["gross_margin"] * 100 / cat_perf["net_order_revenue"].replace(0, pd.NA)).round(2)

    # 4. Store performance
    store_perf = (
        fs_valid.merge(dim_store[["store_key", "store_id", "store_name", "city", "state", "store_type"]], on="store_key", how="left")
        .groupby(["store_id", "store_name", "city", "state", "store_type"], as_index=False)
        .agg(
            total_orders=("order_id", "nunique"),
            units_sold=("quantity", "sum"),
            net_order_revenue=("net_amount", "sum"),
            gross_margin=("gross_margin_amount", "sum"),
        )
        .sort_values("net_order_revenue", ascending=False)
    )
    store_perf["average_order_value"] = (store_perf["net_order_revenue"] / store_perf["total_orders"]).round(2)
    for col in ["net_order_revenue", "gross_margin"]:
        store_perf[col] = store_perf[col].round(2)

    # 5. Customer performance (rolled up to current profile via customer_id)
    curr_cust = dim_customer[dim_customer["is_current_bool"]][["customer_id", "customer_name", "loyalty_tier", "city", "state"]].rename(
        columns={"city": "current_city", "state": "current_state"}
    )
    cust_perf = (
        fs_valid.merge(dim_customer[["customer_key", "customer_id"]], on="customer_key", how="left")
        .merge(curr_cust, on="customer_id", how="left")
        .groupby(["customer_id", "customer_name", "loyalty_tier", "current_city", "current_state"], as_index=False)
        .agg(
            total_orders=("order_id", "nunique"),
            units_purchased=("quantity", "sum"),
            lifetime_net_revenue=("net_amount", "sum"),
        )
        .sort_values("lifetime_net_revenue", ascending=False)
    )
    cust_perf["lifetime_net_revenue"] = cust_perf["lifetime_net_revenue"].round(2)
    cust_perf["average_order_value"] = (cust_perf["lifetime_net_revenue"] / cust_perf["total_orders"]).round(2)

    # 6. Channel comparison (Online vs In-Store)
    channel_perf = (
        fs_valid.merge(dim_channel[["channel_key", "channel_name", "channel_group"]], on="channel_key", how="left")
        .groupby(["channel_name", "channel_group"], as_index=False)
        .agg(
            total_orders=("order_id", "nunique"),
            units_sold=("quantity", "sum"),
            net_order_revenue=("net_amount", "sum"),
        )
        .sort_values("net_order_revenue", ascending=False)
    )
    channel_perf["net_order_revenue"] = channel_perf["net_order_revenue"].round(2)
    channel_perf["average_order_value"] = (channel_perf["net_order_revenue"] / channel_perf["total_orders"]).round(2)

    # 7. Inventory monthly summary
    inv_monthly = (
        fact_inventory.merge(dim_date[["date_key", "year_month", "full_date"]], on="date_key", how="left")
        .groupby(["year_month", "full_date"], as_index=False)
        .agg(
            sku_store_positions=("inventory_key", "count"),
            total_units_on_hand=("quantity_on_hand", "sum"),
            total_stock_value_at_cost=("stock_value_at_cost", "sum"),
            total_stock_value_at_retail=("stock_value_at_retail", "sum"),
            low_stock_positions=("is_low_stock_bool", "sum"),
            out_of_stock_positions=("is_out_of_stock_bool", "sum"),
        )
        .rename(columns={"full_date": "snapshot_date"})
        .sort_values("snapshot_date")
    )
    inv_monthly["low_stock_pct"] = (inv_monthly["low_stock_positions"] * 100 / inv_monthly["sku_store_positions"]).round(2)
    inv_monthly["total_stock_value_at_cost"] = inv_monthly["total_stock_value_at_cost"].round(2)
    inv_monthly["total_stock_value_at_retail"] = inv_monthly["total_stock_value_at_retail"].round(2)

    # 8. Inventory latest snapshot by store & low-stock alerts
    max_dk = int(fact_inventory["date_key"].max())
    inv_latest = fact_inventory[fact_inventory["date_key"] == max_dk].merge(
        dim_date[["date_key", "full_date"]], on="date_key", how="left"
    ).merge(
        dim_store[["store_key", "store_id", "store_name", "city", "state", "store_type"]], on="store_key", how="left"
    ).merge(
        dim_product[["product_key", "product_id", "product_name", "category"]], on="product_key", how="left"
    )
    inv_by_store = (
        inv_latest.groupby(["store_id", "store_name", "city", "state", "store_type", "full_date"], as_index=False)
        .agg(
            product_count=("product_id", "count"),
            total_units_on_hand=("quantity_on_hand", "sum"),
            stock_value_at_cost=("stock_value_at_cost", "sum"),
            low_stock_skus=("is_low_stock_bool", "sum"),
            out_of_stock_skus=("is_out_of_stock_bool", "sum"),
        )
        .rename(columns={"full_date": "snapshot_date"})
        .sort_values(["low_stock_skus", "total_units_on_hand"], ascending=[False, True])
    )
    inv_by_store["stock_value_at_cost"] = inv_by_store["stock_value_at_cost"].round(2)

    low_stock_alerts = inv_latest[inv_latest["is_low_stock_bool"]].copy()
    low_stock_alerts["shortage_units"] = low_stock_alerts["reorder_level"] - low_stock_alerts["quantity_on_hand"]
    low_stock_alerts = (
        low_stock_alerts[
            ["full_date", "store_id", "store_name", "city", "product_id", "product_name", "category", "quantity_on_hand", "reorder_level", "shortage_units", "is_out_of_stock_bool"]
        ]
        .rename(columns={"full_date": "snapshot_date", "is_out_of_stock_bool": "is_out_of_stock"})
        .sort_values(["is_out_of_stock", "shortage_units"], ascending=[False, False])
    )

    return {
        "sales_monthly_trends": monthly,
        "sales_product_performance": prod_perf,
        "sales_category_performance": cat_perf,
        "sales_store_performance": store_perf,
        "sales_customer_performance": cust_perf,
        "sales_channel_comparison": channel_perf,
        "inventory_monthly_summary": inv_monthly,
        "inventory_latest_by_store": inv_by_store,
        "inventory_low_stock_alerts": low_stock_alerts,
    }


def main() -> int:
    logger = get_logger("freshmart.marts", "marts.log")
    cfg = get_database_config()
    engine = create_db_engine(cfg)
    create_postgres_marts(engine, cfg.backend)
    marts = compute_mart_tables(engine, cfg.backend)
    for name, df in marts.items():
        logger.info("Mart %-30s | rows=%6d", name, len(df))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
