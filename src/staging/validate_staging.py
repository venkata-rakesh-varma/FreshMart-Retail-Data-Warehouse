"""
FreshMart Enterprise Retail Data Warehouse
Phase 4: Staging Data Quality Framework

Executes comprehensive SQL/Pandas data-quality checks against the staging
layer and writes audit results into ``dq.dq_check_results`` (and any failed
records into ``dq.rejected_records`` — never silently discarding rows).
"""

from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.utils.config import get_database_config  # noqa: E402
from src.utils.db import create_db_engine, ensure_schemas, execute_sql_file, table_name  # noqa: E402
from src.utils.io_utils import DOCS_DIR, get_logger  # noqa: E402


def init_dq_schema(engine: Engine, backend: str) -> None:
    ensure_schemas(engine, backend)
    if backend == "postgresql":
        execute_sql_file(engine, PROJECT_ROOT / "sql" / "validation" / "01_dq_checks.sql")
    else:
        chk_tbl = table_name("dq", "dq_check_results", backend)
        rej_tbl = table_name("dq", "rejected_records", backend)
        with engine.begin() as conn:
            conn.execute(
                text(
                    f"""
                    CREATE TABLE IF NOT EXISTS {chk_tbl} (
                        check_id INTEGER PRIMARY KEY AUTOINCREMENT,
                        batch_id TEXT NOT NULL,
                        table_name TEXT NOT NULL,
                        check_name TEXT NOT NULL,
                        check_type TEXT NOT NULL,
                        severity TEXT NOT NULL,
                        total_records INTEGER NOT NULL,
                        failed_records INTEGER NOT NULL,
                        pass_rate_pct REAL NOT NULL,
                        status TEXT NOT NULL,
                        details TEXT,
                        checked_at TEXT NOT NULL
                    )
                    """
                )
            )
            conn.execute(
                text(
                    f"""
                    CREATE TABLE IF NOT EXISTS {rej_tbl} (
                        rejection_id INTEGER PRIMARY KEY AUTOINCREMENT,
                        batch_id TEXT NOT NULL,
                        table_name TEXT NOT NULL,
                        business_key TEXT,
                        rejection_reason TEXT NOT NULL,
                        record_payload TEXT NOT NULL,
                        rejected_at TEXT NOT NULL
                    )
                    """
                )
            )


def run_staging_dq_checks(
    engine: Engine,
    backend: str,
    *,
    batch_id: str | None = None,
) -> list[dict[str, Any]]:
    """Run all staging DQ checks and persist audit metrics to dq schema."""
    logger = get_logger("freshmart.dq", "dq_validation.log")
    init_dq_schema(engine, backend)
    batch_id = batch_id or f"DQ_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    checked_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    def t(tbl: str) -> str:
        return table_name("staging", tbl, backend)

    # Read staging tables via SQL (portable across PostgreSQL & SQLite)
    stg: dict[str, pd.DataFrame] = {}
    for stg_tbl in [
        "stg_customers",
        "stg_customer_updates",
        "stg_products",
        "stg_stores",
        "stg_orders",
        "stg_order_items",
        "stg_payments",
        "stg_returns",
        "stg_inventory_snapshots",
        "stg_web_events",
    ]:
        stg[stg_tbl] = pd.read_sql(text(f"SELECT * FROM {t(stg_tbl)}"), engine)

    results: list[dict[str, Any]] = []
    rejected_rows: list[dict[str, Any]] = []

    def record_check(
        tbl: str,
        check_name: str,
        check_type: str,
        severity: str,
        total: int,
        fail_mask: pd.Series,
        pk_col: str | None = None,
        details: str = "",
    ) -> None:
        fail_mask = fail_mask.fillna(False).astype(bool)
        failed = int(fail_mask.sum())
        pass_rate = round(((total - failed) / total) * 100, 2) if total else 100.0
        if failed == 0:
            status = "PASS"
        elif severity == "WARNING":
            status = "WARNING"
        else:
            status = "FAIL"

        results.append(
            {
                "batch_id": batch_id,
                "table_name": tbl,
                "check_name": check_name,
                "check_type": check_type,
                "severity": severity,
                "total_records": int(total),
                "failed_records": failed,
                "pass_rate_pct": pass_rate,
                "status": status,
                "details": details,
                "checked_at": checked_at,
            }
        )

        # Log hard failures into dq.rejected_records (cap at 500 per check to protect table size)
        if status == "FAIL" and failed > 0:
            bad_df = stg[tbl].loc[fail_mask].head(500)
            for _, row in bad_df.iterrows():
                bkey = str(row[pk_col]) if pk_col and pk_col in row else None
                rejected_rows.append(
                    {
                        "batch_id": batch_id,
                        "table_name": tbl,
                        "business_key": bkey,
                        "rejection_reason": check_name,
                        "record_payload": json.dumps(row.astype(str).to_dict()),
                        "rejected_at": checked_at,
                    }
                )

    # 1. Primary-key uniqueness & non-null checks
    pk_map = {
        "stg_customers": "customer_id",
        "stg_customer_updates": "update_id",
        "stg_products": "product_id",
        "stg_stores": "store_id",
        "stg_orders": "order_id",
        "stg_order_items": "order_item_id",
        "stg_payments": "payment_id",
        "stg_returns": "return_id",
        "stg_inventory_snapshots": "inventory_snapshot_id",
        "stg_web_events": "event_id",
    }
    for tbl, pk in pk_map.items():
        df = stg[tbl]
        record_check(tbl, f"pk_not_null:{pk}", "MANDATORY", "ERROR", len(df), df[pk].isna(), pk)
        record_check(tbl, f"pk_unique:{pk}", "UNIQUENESS", "ERROR", len(df), df[pk].duplicated(keep=False), pk)

    # 2. Referential-integrity checks
    fk_checks = [
        ("stg_orders", "customer_id", "stg_customers", "customer_id", False),
        ("stg_orders", "store_id", "stg_stores", "store_id", False),
        ("stg_order_items", "order_id", "stg_orders", "order_id", False),
        ("stg_order_items", "product_id", "stg_products", "product_id", False),
        ("stg_payments", "order_id", "stg_orders", "order_id", False),
        ("stg_returns", "order_id", "stg_orders", "order_id", False),
        ("stg_returns", "order_item_id", "stg_order_items", "order_item_id", False),
        ("stg_customer_updates", "customer_id", "stg_customers", "customer_id", False),
        ("stg_inventory_snapshots", "store_id", "stg_stores", "store_id", False),
        ("stg_inventory_snapshots", "product_id", "stg_products", "product_id", False),
        ("stg_web_events", "customer_id", "stg_customers", "customer_id", True),
        ("stg_web_events", "product_id", "stg_products", "product_id", True),
    ]
    for c_tbl, c_col, p_tbl, p_col, nullable in fk_checks:
        cdf = stg[c_tbl]
        pkeys = set(stg[p_tbl][p_col].dropna())
        if nullable:
            fail = cdf[c_col].notna() & ~cdf[c_col].isin(pkeys)
        else:
            fail = cdf[c_col].isna() | ~cdf[c_col].isin(pkeys)
        record_check(c_tbl, f"fk:{c_col}->{p_tbl}.{p_col}", "REFERENTIAL_INTEGRITY", "ERROR", len(cdf), fail, pk_map[c_tbl])

    # 3. Numerical & date business-rule checks
    oi = stg["stg_order_items"]
    record_check("stg_order_items", "quantity_positive", "BUSINESS_RULE", "ERROR", len(oi), oi["quantity"] <= 0, "order_item_id")
    record_check("stg_order_items", "unit_price_positive", "BUSINESS_RULE", "ERROR", len(oi), oi["unit_price"] <= 0, "order_item_id")
    record_check(
        "stg_order_items",
        "discount_within_gross",
        "BUSINESS_RULE",
        "ERROR",
        len(oi),
        oi["discount_amount"] > (oi["quantity"] * oi["unit_price"] + 0.01),
        "order_item_id",
    )

    pr = stg["stg_products"]
    record_check("stg_products", "unit_price_positive", "BUSINESS_RULE", "ERROR", len(pr), pr["unit_price"] <= 0, "product_id")
    record_check("stg_products", "cost_price_positive", "BUSINESS_RULE", "ERROR", len(pr), pr["cost_price"] <= 0, "product_id")

    inv = stg["stg_inventory_snapshots"]
    record_check("stg_inventory_snapshots", "quantity_on_hand_non_negative", "BUSINESS_RULE", "ERROR", len(inv), inv["quantity_on_hand"] < 0, "inventory_snapshot_id")

    # Payment reconciliation
    ord_net = (oi.assign(net=oi["quantity"] * oi["unit_price"] - oi["discount_amount"])
               .groupby("order_id", as_index=False)["net"].sum())
    pay = stg["stg_payments"].merge(ord_net, on="order_id", how="left")
    diff_mask = (pay["payment_amount"] - pay["net"].fillna(0)).abs() > 0.05
    record_check("stg_payments", "payment_matches_order_items_total", "RECONCILIATION", "ERROR", len(pay), diff_mask, "payment_id")

    # Warning checks (preserved flags)
    cu_df = stg["stg_customer_updates"]
    ord_df = stg["stg_orders"]
    cust_df = stg["stg_customers"]
    record_check(
        "stg_customers",
        "underage_signup_flag",
        "WARNING_FLAG",
        "WARNING",
        len(cust_df),
        cust_df["dq_flag_underage_signup"].astype(str).str.lower().isin(["true", "1"]),
        "customer_id",
        "Preserved and flagged (not rejected).",
    )
    record_check(
        "stg_customer_updates",
        "update_before_signup_flag",
        "WARNING_FLAG",
        "WARNING",
        len(cu_df),
        cu_df["dq_flag_before_signup"].astype(str).str.lower().isin(["true", "1"]),
        "update_id",
        "Preserved and flagged (not rejected).",
    )
    record_check(
        "stg_orders",
        "order_before_signup_flag",
        "WARNING_FLAG",
        "WARNING",
        len(ord_df),
        ord_df["dq_flag_before_signup"].astype(str).str.lower().isin(["true", "1"]),
        "order_id",
        "Preserved and flagged (not rejected).",
    )

    # Persist results into dq schema
    chk_tbl = table_name("dq", "dq_check_results", backend)
    rej_tbl = table_name("dq", "rejected_records", backend)
    results_df = pd.DataFrame(results)
    if backend == "postgresql":
        results_df["checked_at"] = pd.to_datetime(results_df["checked_at"])
    with engine.begin() as conn:
        results_df.to_sql(
            name="dq_check_results" if backend == "postgresql" else chk_tbl,
            con=conn,
            schema="dq" if backend == "postgresql" else None,
            if_exists="append",
            index=False,
        )
        if rejected_rows:
            rej_df = pd.DataFrame(rejected_rows)
            if backend == "postgresql":
                rej_df["rejected_at"] = pd.to_datetime(rej_df["rejected_at"])
            rej_df.to_sql(
                name="rejected_records" if backend == "postgresql" else rej_tbl,
                con=conn,
                schema="dq" if backend == "postgresql" else None,
                if_exists="append",
                index=False,
            )

    fails = sum(1 for r in results if r["status"] == "FAIL")
    warns = sum(1 for r in results if r["status"] == "WARNING")
    logger.info("DQ validation complete | checks=%d | FAIL=%d | WARNING=%d", len(results), fails, warns)

    # Write consolidated DQ report
    report_lines = [
        "# FreshMart Retail Data Warehouse — Data Quality Report (Staging Layer)",
        "",
        f"- **Batch ID:** `{batch_id}`",
        f"- **Backend:** `{backend}`",
        f"- **Checked at:** {checked_at}",
        f"- **Total checks executed:** {len(results)}",
        f"- **PASS:** {sum(1 for r in results if r['status'] == 'PASS')} | **WARNING:** {warns} | **FAIL:** {fails}",
        "",
        "| Table | Check | Type | Severity | Total | Failed | Pass % | Status | Details |",
        "|---|---|---|---|---:|---:|---:|---|---|",
    ]
    for r in results:
        report_lines.append(
            f"| `{r['table_name']}` | `{r['check_name']}` | {r['check_type']} | {r['severity']} | "
            f"{r['total_records']:,} | {r['failed_records']:,} | {r['pass_rate_pct']:.2f}% | **{r['status']}** | {r['details'] or '—'} |"
        )
    (DOCS_DIR / "data_quality_report.md").write_text("\n".join(report_lines) + "\n", encoding="utf-8")

    return results


def main() -> int:
    cfg = get_database_config()
    engine = create_db_engine(cfg)
    run_staging_dq_checks(engine, cfg.backend)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
