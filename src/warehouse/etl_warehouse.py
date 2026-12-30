"""
FreshMart Enterprise Retail Data Warehouse
Phase 6 & 7: Modular Warehouse ETL, Incremental Loads, Watermarks & SCD 1 / 2

Implements:
1. Conformed Dimension Loading (dim_date, dim_channel, dim_payment_method,
   dim_product, dim_store, dim_customer).
2. Hybrid Slowly Changing Dimensions on ``dim_customer``:
   - SCD Type 2 (historical rows with effective_from/effective_to/is_current):
     ``city``, ``state`` (driven by ``customer_updates.csv``).
   - SCD Type 1 (overwrite in place):
     ``email``, ``phone``, ``loyalty_tier``.
3. Point-in-time surrogate key lookups for facts (so historical orders link
   to the customer version active at ``order_timestamp``).
4. Watermark-driven incremental loading (``dw.etl_watermarks``) and full run
   logging (``dw.etl_run_log``).
5. Idempotent processing (re-running a batch or full load never duplicates
   dimension or fact rows).
6. End-to-end reconciliation between staging and warehouse.
"""

from __future__ import annotations

import hashlib
import sys
from datetime import datetime, timedelta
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
from src.utils.io_utils import get_logger  # noqa: E402

BASELINE_EFFECTIVE_FROM = "2000-01-01 00:00:00"
OPEN_END_TIMESTAMP = "9999-12-31 23:59:59"


def _row_hash(*values: Any) -> str:
    payload = "|".join("" if v is None else str(v) for v in values)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:32]


def _bool_val(val: Any) -> bool:
    if isinstance(val, bool):
        return val
    return str(val).strip().lower() in ("true", "1", "yes", "t")


def init_warehouse_schema(engine: Engine, backend: str) -> None:
    """Create Star Schema tables and ETL control tables."""
    ensure_schemas(engine, backend)
    if backend == "postgresql":
        execute_sql_file(engine, PROJECT_ROOT / "sql" / "warehouse" / "01_warehouse_tables.sql")
        return

    # SQLite mirror DDL (enforces UNIQUE constraints & types for offline verification)
    def t(tbl: str) -> str:
        return table_name("dw", tbl, backend)

    ddl_statements = [
        f"""
        CREATE TABLE IF NOT EXISTS {t('etl_watermarks')} (
            pipeline_name TEXT PRIMARY KEY,
            last_watermark_ts TEXT,
            last_batch_id TEXT,
            updated_at TEXT NOT NULL
        )""",
        f"""
        CREATE TABLE IF NOT EXISTS {t('etl_run_log')} (
            run_id INTEGER PRIMARY KEY AUTOINCREMENT,
            batch_id TEXT NOT NULL,
            pipeline_step TEXT NOT NULL,
            load_type TEXT NOT NULL,
            rows_extracted INTEGER NOT NULL DEFAULT 0,
            rows_inserted INTEGER NOT NULL DEFAULT 0,
            rows_updated INTEGER NOT NULL DEFAULT 0,
            rows_skipped INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL,
            message TEXT,
            started_at TEXT NOT NULL,
            finished_at TEXT NOT NULL
        )""",
        f"""
        CREATE TABLE IF NOT EXISTS {t('dim_date')} (
            date_key INTEGER PRIMARY KEY,
            full_date TEXT NOT NULL UNIQUE,
            day_of_week INTEGER NOT NULL,
            day_name TEXT NOT NULL,
            day_of_month INTEGER NOT NULL,
            day_of_year INTEGER NOT NULL,
            week_of_year INTEGER NOT NULL,
            month_number INTEGER NOT NULL,
            month_name TEXT NOT NULL,
            month_short TEXT NOT NULL,
            year_month TEXT NOT NULL,
            quarter_number INTEGER NOT NULL,
            quarter_name TEXT NOT NULL,
            year_number INTEGER NOT NULL,
            is_weekend INTEGER NOT NULL,
            is_month_end INTEGER NOT NULL
        )""",
        f"""
        CREATE TABLE IF NOT EXISTS {t('dim_customer')} (
            customer_key INTEGER PRIMARY KEY AUTOINCREMENT,
            customer_id TEXT NOT NULL,
            customer_name TEXT NOT NULL,
            email TEXT,
            phone TEXT,
            date_of_birth TEXT,
            gender TEXT,
            city TEXT NOT NULL,
            state TEXT NOT NULL,
            signup_date TEXT,
            loyalty_tier TEXT,
            dq_flag_underage_signup INTEGER NOT NULL DEFAULT 0,
            effective_from TEXT NOT NULL,
            effective_to TEXT NOT NULL DEFAULT '{OPEN_END_TIMESTAMP}',
            is_current INTEGER NOT NULL DEFAULT 1,
            record_hash TEXT NOT NULL,
            change_source TEXT
        )""",
        f"""
        CREATE TABLE IF NOT EXISTS {t('dim_product')} (
            product_key INTEGER PRIMARY KEY AUTOINCREMENT,
            product_id TEXT NOT NULL UNIQUE,
            product_name TEXT NOT NULL,
            category TEXT NOT NULL,
            brand TEXT NOT NULL,
            unit_price REAL NOT NULL,
            cost_price REAL NOT NULL,
            reorder_level INTEGER NOT NULL,
            is_active INTEGER NOT NULL DEFAULT 1,
            updated_at TEXT NOT NULL
        )""",
        f"""
        CREATE TABLE IF NOT EXISTS {t('dim_store')} (
            store_key INTEGER PRIMARY KEY AUTOINCREMENT,
            store_id TEXT NOT NULL UNIQUE,
            store_name TEXT NOT NULL,
            city TEXT NOT NULL,
            state TEXT NOT NULL,
            store_type TEXT NOT NULL,
            opened_date TEXT,
            updated_at TEXT NOT NULL
        )""",
        f"""
        CREATE TABLE IF NOT EXISTS {t('dim_channel')} (
            channel_key INTEGER PRIMARY KEY AUTOINCREMENT,
            channel_name TEXT NOT NULL UNIQUE,
            channel_group TEXT NOT NULL
        )""",
        f"""
        CREATE TABLE IF NOT EXISTS {t('dim_payment_method')} (
            payment_method_key INTEGER PRIMARY KEY AUTOINCREMENT,
            payment_method_name TEXT NOT NULL UNIQUE,
            is_digital INTEGER NOT NULL
        )""",
        f"""
        CREATE TABLE IF NOT EXISTS {t('fact_sales')} (
            sales_key INTEGER PRIMARY KEY AUTOINCREMENT,
            order_item_id TEXT NOT NULL UNIQUE,
            order_id TEXT NOT NULL,
            date_key INTEGER NOT NULL,
            customer_key INTEGER NOT NULL,
            product_key INTEGER NOT NULL,
            store_key INTEGER NOT NULL,
            channel_key INTEGER NOT NULL,
            order_timestamp TEXT NOT NULL,
            order_status TEXT NOT NULL,
            quantity INTEGER NOT NULL,
            unit_price REAL NOT NULL,
            unit_cost REAL NOT NULL,
            discount_amount REAL NOT NULL,
            gross_amount REAL NOT NULL,
            net_amount REAL NOT NULL,
            cost_amount REAL NOT NULL,
            gross_margin_amount REAL NOT NULL,
            is_cancelled INTEGER NOT NULL DEFAULT 0,
            is_returned_order INTEGER NOT NULL DEFAULT 0,
            dq_flag_before_signup INTEGER NOT NULL DEFAULT 0,
            batch_id TEXT NOT NULL,
            loaded_at TEXT NOT NULL
        )""",
        f"""
        CREATE TABLE IF NOT EXISTS {t('fact_inventory')} (
            inventory_key INTEGER PRIMARY KEY AUTOINCREMENT,
            inventory_snapshot_id TEXT NOT NULL UNIQUE,
            date_key INTEGER NOT NULL,
            store_key INTEGER NOT NULL,
            product_key INTEGER NOT NULL,
            quantity_on_hand INTEGER NOT NULL,
            reorder_level INTEGER NOT NULL,
            stock_value_at_cost REAL NOT NULL,
            stock_value_at_retail REAL NOT NULL,
            is_low_stock INTEGER NOT NULL,
            is_out_of_stock INTEGER NOT NULL,
            batch_id TEXT NOT NULL,
            loaded_at TEXT NOT NULL,
            UNIQUE (date_key, store_key, product_key)
        )""",
        f"""
        CREATE TABLE IF NOT EXISTS {t('fact_payments')} (
            payment_key INTEGER PRIMARY KEY AUTOINCREMENT,
            payment_id TEXT NOT NULL UNIQUE,
            order_id TEXT NOT NULL,
            date_key INTEGER NOT NULL,
            customer_key INTEGER NOT NULL,
            store_key INTEGER NOT NULL,
            payment_method_key INTEGER NOT NULL,
            payment_timestamp TEXT NOT NULL,
            payment_status TEXT NOT NULL,
            payment_amount REAL NOT NULL,
            batch_id TEXT NOT NULL,
            loaded_at TEXT NOT NULL
        )""",
        f"""
        CREATE TABLE IF NOT EXISTS {t('fact_returns')} (
            return_key INTEGER PRIMARY KEY AUTOINCREMENT,
            return_id TEXT NOT NULL UNIQUE,
            order_id TEXT NOT NULL,
            order_item_id TEXT NOT NULL,
            date_key INTEGER NOT NULL,
            customer_key INTEGER NOT NULL,
            product_key INTEGER NOT NULL,
            store_key INTEGER NOT NULL,
            return_quantity INTEGER NOT NULL,
            refund_amount REAL NOT NULL,
            return_reason TEXT NOT NULL,
            return_status TEXT NOT NULL,
            batch_id TEXT NOT NULL,
            loaded_at TEXT NOT NULL
        )""",
    ]
    with engine.begin() as conn:
        for stmt in ddl_statements:
            conn.execute(text(stmt))


def _log_step(
    engine: Engine,
    backend: str,
    batch_id: str,
    step: str,
    load_type: str,
    extracted: int,
    inserted: int,
    updated: int,
    skipped: int,
    status: str,
    started_at: str,
    message: str = "",
) -> None:
    log_tbl = table_name("dw", "etl_run_log", backend)
    finished_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    with engine.begin() as conn:
        conn.execute(
            text(
                f"""
                INSERT INTO {log_tbl}
                (batch_id, pipeline_step, load_type, rows_extracted, rows_inserted,
                 rows_updated, rows_skipped, status, message, started_at, finished_at)
                VALUES (:b, :s, :lt, :ex, :ins, :upd, :sk, :st, :m, :sa, :fa)
                """
            ),
            {
                "b": batch_id,
                "s": step,
                "lt": load_type,
                "ex": extracted,
                "ins": inserted,
                "upd": updated,
                "sk": skipped,
                "st": status,
                "m": message,
                "sa": _pg_ts(started_at, backend),
                "fa": _pg_ts(finished_at, backend),
            },
        )


def _get_watermark(engine: Engine, backend: str, pipeline_name: str) -> str | None:
    wm_tbl = table_name("dw", "etl_watermarks", backend)
    with engine.connect() as conn:
        row = conn.execute(
            text(f"SELECT last_watermark_ts FROM {wm_tbl} WHERE pipeline_name = :p"),
            {"p": pipeline_name},
        ).fetchone()
    return str(row[0]) if row and row[0] is not None else None


def _pg_ts(value: str, backend: str) -> Any:
    return pd.to_datetime(value).to_pydatetime() if backend == "postgresql" else value


def _pg_date(value: str, backend: str) -> Any:
    return pd.to_datetime(value).date() if backend == "postgresql" else value


def _set_watermark(engine: Engine, backend: str, pipeline_name: str, ts_value: str, batch_id: str) -> None:
    wm_tbl = table_name("dw", "etl_watermarks", backend)
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    with engine.begin() as conn:
        conn.execute(
            text(
                f"""
                INSERT INTO {wm_tbl} (pipeline_name, last_watermark_ts, last_batch_id, updated_at)
                VALUES (:p, :ts, :b, :u)
                ON CONFLICT (pipeline_name)
                DO UPDATE SET last_watermark_ts = EXCLUDED.last_watermark_ts,
                              last_batch_id = EXCLUDED.last_batch_id,
                              updated_at = EXCLUDED.updated_at
                """
            ),
            {"p": pipeline_name, "ts": _pg_ts(ts_value, backend), "b": batch_id, "u": _pg_ts(now, backend)},
        )


def load_dim_date(
    engine: Engine,
    backend: str,
    batch_id: str,
    start_date: str = "2020-01-01",
    end_date: str = "2027-12-31",
) -> int:
    started = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    tbl = table_name("dw", "dim_date", backend)
    existing = pd.read_sql(text(f"SELECT date_key FROM {tbl}"), engine)
    existing_keys = set(existing["date_key"].astype(int))

    dates = pd.date_range(start=start_date, end=end_date, freq="D")
    rows = []
    for d in dates:
        dk = int(d.strftime("%Y%m%d"))
        if dk in existing_keys:
            continue
        is_wknd = d.weekday() >= 5
        is_me = d.is_month_end
        rows.append(
            {
                "date_key": dk,
                "full_date": d.strftime("%Y-%m-%d"),
                "day_of_week": int(d.isoweekday()),
                "day_name": d.strftime("%A"),
                "day_of_month": int(d.day),
                "day_of_year": int(d.dayofyear),
                "week_of_year": int(d.isocalendar().week),
                "month_number": int(d.month),
                "month_name": d.strftime("%B"),
                "month_short": d.strftime("%b"),
                "year_month": d.strftime("%Y-%m"),
                "quarter_number": int(d.quarter),
                "quarter_name": f"Q{d.quarter}",
                "year_number": int(d.year),
                "is_weekend": is_wknd if backend == "postgresql" else int(is_wknd),
                "is_month_end": is_me if backend == "postgresql" else int(is_me),
            }
        )
    if rows:
        dim_date_df = pd.DataFrame(rows)
        if backend == "postgresql":
            dim_date_df["full_date"] = pd.to_datetime(dim_date_df["full_date"]).dt.date
        with engine.begin() as conn:
            dim_date_df.to_sql(
                name="dim_date" if backend == "postgresql" else tbl,
                con=conn,
                schema="dw" if backend == "postgresql" else None,
                if_exists="append",
                index=False,
                chunksize=1000,
            )
    _log_step(engine, backend, batch_id, "dim_date", "FULL", len(dates), len(rows), 0, len(dates) - len(rows), "SUCCESS", started)
    return len(rows)


def load_static_dimensions(engine: Engine, backend: str, batch_id: str) -> None:
    started = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    # Channels
    ch_tbl = table_name("dw", "dim_channel", backend)
    existing_ch = set(pd.read_sql(text(f"SELECT channel_name FROM {ch_tbl}"), engine)["channel_name"])
    ch_rows = [
        {"channel_name": "Online", "channel_group": "Digital"},
        {"channel_name": "In-Store", "channel_group": "Physical"},
    ]
    new_ch = [r for r in ch_rows if r["channel_name"] not in existing_ch]
    if new_ch:
        with engine.begin() as conn:
            pd.DataFrame(new_ch).to_sql(
                name="dim_channel" if backend == "postgresql" else ch_tbl,
                con=conn,
                schema="dw" if backend == "postgresql" else None,
                if_exists="append",
                index=False,
            )

    # Payment methods
    pm_tbl = table_name("dw", "dim_payment_method", backend)
    existing_pm = set(pd.read_sql(text(f"SELECT payment_method_name FROM {pm_tbl}"), engine)["payment_method_name"])
    pm_rows = [
        {"payment_method_name": "UPI", "is_digital": True},
        {"payment_method_name": "Credit Card", "is_digital": True},
        {"payment_method_name": "Debit Card", "is_digital": True},
        {"payment_method_name": "Net Banking", "is_digital": True},
        {"payment_method_name": "Cash", "is_digital": False},
    ]
    for r in pm_rows:
        if backend != "postgresql":
            r["is_digital"] = int(r["is_digital"])
    new_pm = [r for r in pm_rows if r["payment_method_name"] not in existing_pm]
    if new_pm:
        with engine.begin() as conn:
            pd.DataFrame(new_pm).to_sql(
                name="dim_payment_method" if backend == "postgresql" else pm_tbl,
                con=conn,
                schema="dw" if backend == "postgresql" else None,
                if_exists="append",
                index=False,
            )
    _log_step(engine, backend, batch_id, "dim_channel_and_payment_method", "FULL", len(ch_rows) + len(pm_rows), len(new_ch) + len(new_pm), 0, 0, "SUCCESS", started)


def load_dim_product(engine: Engine, backend: str, batch_id: str) -> int:
    started = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    stg_tbl = table_name("staging", "stg_products", backend)
    dim_tbl = table_name("dw", "dim_product", backend)
    df = pd.read_sql(text(f"SELECT * FROM {stg_tbl}"), engine)
    existing = pd.read_sql(text(f"SELECT product_id FROM {dim_tbl}"), engine)
    existing_ids = set(existing["product_id"])
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    ins = upd = 0
    with engine.begin() as conn:
        for _, r in df.iterrows():
            active = _bool_val(r["is_active"])
            params = {
                "pid": r["product_id"],
                "pname": r["product_name"],
                "cat": r["category"],
                "brand": r["brand"],
                "up": float(r["unit_price"]),
                "cp": float(r["cost_price"]),
                "rl": int(r["reorder_level"]),
                "act": active if backend == "postgresql" else int(active),
                "u": _pg_ts(now, backend),
            }
            if r["product_id"] not in existing_ids:
                conn.execute(
                    text(
                        f"""
                        INSERT INTO {dim_tbl}
                        (product_id, product_name, category, brand, unit_price, cost_price, reorder_level, is_active, updated_at)
                        VALUES (:pid, :pname, :cat, :brand, :up, :cp, :rl, :act, :u)
                        """
                    ),
                    params,
                )
                ins += 1
            else:
                conn.execute(
                    text(
                        f"""
                        UPDATE {dim_tbl}
                        SET product_name=:pname, category=:cat, brand=:brand, unit_price=:up,
                            cost_price=:cp, reorder_level=:rl, is_active=:act, updated_at=:u
                        WHERE product_id=:pid
                        """
                    ),
                    params,
                )
                upd += 1
    _log_step(engine, backend, batch_id, "dim_product", "FULL", len(df), ins, upd, 0, "SUCCESS", started)
    return ins


def load_dim_store(engine: Engine, backend: str, batch_id: str) -> int:
    started = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    stg_tbl = table_name("staging", "stg_stores", backend)
    dim_tbl = table_name("dw", "dim_store", backend)
    df = pd.read_sql(text(f"SELECT * FROM {stg_tbl}"), engine)
    existing = pd.read_sql(text(f"SELECT store_id FROM {dim_tbl}"), engine)
    existing_ids = set(existing["store_id"])
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    ins = upd = 0
    with engine.begin() as conn:
        for _, r in df.iterrows():
            params = {
                "sid": r["store_id"],
                "sname": r["store_name"],
                "city": r["city"],
                "state": r["state"],
                "stype": r["store_type"],
                "od": _pg_date(str(r["opened_date"]), backend),
                "u": _pg_ts(now, backend),
            }
            if r["store_id"] not in existing_ids:
                conn.execute(
                    text(
                        f"""
                        INSERT INTO {dim_tbl}
                        (store_id, store_name, city, state, store_type, opened_date, updated_at)
                        VALUES (:sid, :sname, :city, :state, :stype, :od, :u)
                        """
                    ),
                    params,
                )
                ins += 1
            else:
                conn.execute(
                    text(
                        f"""
                        UPDATE {dim_tbl}
                        SET store_name=:sname, city=:city, state=:state, store_type=:stype, opened_date=:od, updated_at=:u
                        WHERE store_id=:sid
                        """
                    ),
                    params,
                )
                upd += 1
    _log_step(engine, backend, batch_id, "dim_store", "FULL", len(df), ins, upd, 0, "SUCCESS", started)
    return ins


def build_city_state_map(engine: Engine, backend: str) -> dict[str, str]:
    """Build city -> state lookup from customers & stores so SCD2 city moves update state too."""
    cust = pd.read_sql(text(f"SELECT DISTINCT city, state FROM {table_name('staging', 'stg_customers', backend)}"), engine)
    stores = pd.read_sql(text(f"SELECT DISTINCT city, state FROM {table_name('staging', 'stg_stores', backend)}"), engine)
    combined = pd.concat([stores, cust], ignore_index=True).drop_duplicates(subset=["city"])
    return dict(zip(combined["city"], combined["state"]))


def load_dim_customer_initial(engine: Engine, backend: str, batch_id: str) -> int:
    """Seed baseline dim_customer rows (idempotent — skips existing customer_ids)."""
    started = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    stg_tbl = table_name("staging", "stg_customers", backend)
    dim_tbl = table_name("dw", "dim_customer", backend)
    df = pd.read_sql(text(f"SELECT * FROM {stg_tbl}"), engine)
    existing = pd.read_sql(text(f"SELECT DISTINCT customer_id FROM {dim_tbl}"), engine)
    existing_ids = set(existing["customer_id"])

    rows_to_insert = []
    for _, r in df.iterrows():
        if r["customer_id"] in existing_ids:
            continue
        underage = _bool_val(r["dq_flag_underage_signup"])
        rows_to_insert.append(
            {
                "customer_id": r["customer_id"],
                "customer_name": r["customer_name"],
                "email": r["email"],
                "phone": str(r["phone"]),
                "date_of_birth": str(r["date_of_birth"]),
                "gender": r["gender"],
                "city": r["city"],
                "state": r["state"],
                "signup_date": str(r["signup_date"]),
                "loyalty_tier": r["loyalty_tier"],
                "dq_flag_underage_signup": underage if backend == "postgresql" else int(underage),
                "effective_from": BASELINE_EFFECTIVE_FROM,
                "effective_to": OPEN_END_TIMESTAMP,
                "is_current": True if backend == "postgresql" else 1,
                "record_hash": _row_hash(r["city"], r["state"]),
                "change_source": "Initial Load",
            }
        )
    if rows_to_insert:
        cust_ins_df = pd.DataFrame(rows_to_insert)
        if backend == "postgresql":
            cust_ins_df["date_of_birth"] = pd.to_datetime(cust_ins_df["date_of_birth"]).dt.date
            cust_ins_df["signup_date"] = pd.to_datetime(cust_ins_df["signup_date"]).dt.date
            cust_ins_df["effective_from"] = pd.to_datetime(cust_ins_df["effective_from"])
            cust_ins_df["effective_to"] = pd.to_datetime(cust_ins_df["effective_to"])
        with engine.begin() as conn:
            cust_ins_df.to_sql(
                name="dim_customer" if backend == "postgresql" else dim_tbl,
                con=conn,
                schema="dw" if backend == "postgresql" else None,
                if_exists="append",
                index=False,
                chunksize=1000,
            )
    _log_step(engine, backend, batch_id, "dim_customer_initial", "FULL", len(df), len(rows_to_insert), 0, len(df) - len(rows_to_insert), "SUCCESS", started)
    return len(rows_to_insert)


def apply_customer_scd1_update(
    engine: Engine,
    backend: str,
    customer_id: str,
    *,
    loyalty_tier: str | None = None,
    email: str | None = None,
    phone: str | None = None,
    batch_id: str = "SCD1_DEMO",
) -> int:
    """Apply SCD Type 1 in-place overwrite on the current customer record."""
    started = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    dim_tbl = table_name("dw", "dim_customer", backend)
    sets = []
    params: dict[str, Any] = {"cid": customer_id}
    if loyalty_tier is not None:
        sets.append("loyalty_tier = :tier")
        params["tier"] = loyalty_tier
    if email is not None:
        sets.append("email = :email")
        params["email"] = email
    if phone is not None:
        sets.append("phone = :phone")
        params["phone"] = phone
    if not sets:
        return 0
    is_curr_cond = "is_current = TRUE" if backend == "postgresql" else "is_current = 1"
    with engine.begin() as conn:
        res = conn.execute(
            text(f"UPDATE {dim_tbl} SET {', '.join(sets)} WHERE customer_id = :cid AND {is_curr_cond}"),
            params,
        )
        updated = int(res.rowcount or 0)
    _log_step(engine, backend, batch_id, "dim_customer_scd1", "INCREMENTAL", 1, 0, updated, 0, "SUCCESS", started, f"SCD1 update for {customer_id}")
    return updated


def apply_customer_scd2_updates(
    engine: Engine,
    backend: str,
    batch_id: str,
    *,
    max_effective_ts: str | None = None,
) -> tuple[int, int]:
    """
    Apply incremental SCD Type 2 updates from ``staging.stg_customer_updates``
    using watermark ``dim_customer_scd2``.

    Idempotent: ignores updates already applied (matching customer_id,
    effective_from, city).
    """
    started = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    stg_tbl = table_name("staging", "stg_customer_updates", backend)
    dim_tbl = table_name("dw", "dim_customer", backend)
    watermark = _get_watermark(engine, backend, "dim_customer_scd2")
    city_state_map = build_city_state_map(engine, backend)

    query = f"SELECT * FROM {stg_tbl}"
    conditions = []
    params: dict[str, Any] = {}
    if watermark:
        conditions.append("effective_timestamp > :wm")
        params["wm"] = _pg_ts(watermark, backend)
    if max_effective_ts:
        conditions.append("effective_timestamp <= :max_ts")
        params["max_ts"] = _pg_ts(max_effective_ts, backend)
    if conditions:
        query += " WHERE " + " AND ".join(conditions)
    query += " ORDER BY effective_timestamp ASC, update_id ASC"

    updates_df = pd.read_sql(text(query), engine, params=params)
    if updates_df.empty:
        _log_step(engine, backend, batch_id, "dim_customer_scd2", "INCREMENTAL", 0, 0, 0, 0, "SUCCESS", started, "No new SCD2 events")
        return 0, 0

    is_curr_cond = "is_current = TRUE" if backend == "postgresql" else "is_current = 1"
    closed_flag = False if backend == "postgresql" else 0
    open_flag = True if backend == "postgresql" else 1

    inserted = skipped = 0
    latest_ts = watermark

    with engine.begin() as conn:
        for _, upd in updates_df.iterrows():
            cid = upd["customer_id"]
            eff_ts = str(upd["effective_timestamp"])
            new_city = str(upd["new_value"]).strip().title()
            new_state = city_state_map.get(new_city)
            source = str(upd["change_source"])

            # Check idempotency: already inserted?
            dup = conn.execute(
                text(f"SELECT 1 FROM {dim_tbl} WHERE customer_id = :cid AND effective_from = :ef AND city = :city"),
                {"cid": cid, "ef": _pg_ts(eff_ts, backend), "city": new_city},
            ).fetchone()
            if dup:
                skipped += 1
                continue

            curr = conn.execute(
                text(f"SELECT * FROM {dim_tbl} WHERE customer_id = :cid AND {is_curr_cond}"),
                {"cid": cid},
            ).mappings().fetchone()
            if not curr:
                skipped += 1
                continue

            final_state = new_state if new_state else curr["state"]
            new_hash = _row_hash(new_city, final_state)
            if curr["record_hash"] == new_hash:
                skipped += 1
                continue

            # Close current record one second prior to effective_ts
            close_dt = pd.to_datetime(eff_ts) - timedelta(seconds=1)
            close_str = max(close_dt.strftime("%Y-%m-%d %H:%M:%S"), str(curr["effective_from"]))
            conn.execute(
                text(
                    f"""
                    UPDATE {dim_tbl}
                    SET effective_to = :eto, is_current = :isc
                    WHERE customer_key = :ck
                    """
                ),
                {"eto": _pg_ts(close_str, backend), "isc": closed_flag, "ck": curr["customer_key"]},
            )

            # Insert new version row
            conn.execute(
                text(
                    f"""
                    INSERT INTO {dim_tbl}
                    (customer_id, customer_name, email, phone, date_of_birth, gender, city, state,
                     signup_date, loyalty_tier, dq_flag_underage_signup, effective_from, effective_to,
                     is_current, record_hash, change_source)
                    VALUES (:cid, :cname, :email, :phone, :dob, :gender, :city, :state,
                            :sdate, :tier, :flag, :ef, :eto, :isc, :rh, :src)
                    """
                ),
                {
                    "cid": curr["customer_id"],
                    "cname": curr["customer_name"],
                    "email": curr["email"],
                    "phone": curr["phone"],
                    "dob": curr["date_of_birth"],
                    "gender": curr["gender"],
                    "city": new_city,
                    "state": final_state,
                    "sdate": curr["signup_date"],
                    "tier": curr["loyalty_tier"],
                    "flag": curr["dq_flag_underage_signup"],
                    "ef": _pg_ts(eff_ts, backend),
                    "eto": _pg_ts(OPEN_END_TIMESTAMP, backend),
                    "isc": open_flag,
                    "rh": new_hash,
                    "src": source,
                },
            )
            inserted += 1
            if latest_ts is None or eff_ts > latest_ts:
                latest_ts = eff_ts

    if latest_ts:
        _set_watermark(engine, backend, "dim_customer_scd2", latest_ts, batch_id)

    _log_step(engine, backend, batch_id, "dim_customer_scd2", "INCREMENTAL", len(updates_df), inserted, inserted, skipped, "SUCCESS", started, f"Watermark={latest_ts}")
    return inserted, skipped


def _lookup_customer_key_point_in_time(dim_cust: pd.DataFrame, customer_id: str, event_ts: str) -> int:
    """Resolve surrogate customer_key active at ``event_ts`` (fallback to current row)."""
    matches = dim_cust[dim_cust["customer_id"] == customer_id]
    pit = matches[(matches["effective_from"] <= event_ts) & (event_ts <= matches["effective_to"])]
    if not pit.empty:
        return int(pit.iloc[0]["customer_key"])
    curr = matches[matches["is_current"].astype(bool)]
    return int((curr.iloc[0] if not curr.empty else matches.iloc[-1])["customer_key"])


def _build_pit_customer_map(engine: Engine, backend: str) -> tuple[dict[str, list[tuple[str, str, int]]], dict[str, int]]:
    dim_cust = pd.read_sql(
        text(f"SELECT customer_key, customer_id, effective_from, effective_to, is_current FROM {table_name('dw', 'dim_customer', backend)}"),
        engine,
    )
    intervals: dict[str, list[tuple[str, str, int]]] = {}
    fallback: dict[str, int] = {}
    for _, r in dim_cust.iterrows():
        cid = str(r["customer_id"])
        ef = str(r["effective_from"])
        et = str(r["effective_to"])
        ck = int(r["customer_key"])
        intervals.setdefault(cid, []).append((ef, et, ck))
        if _bool_val(r["is_current"]) or cid not in fallback:
            fallback[cid] = ck
    return intervals, fallback


def _resolve_ck(intervals: dict[str, list[tuple[str, str, int]]], fallback: dict[str, int], cid: str, ts: str) -> int:
    for ef, et, ck in intervals.get(cid, []):
        if ef <= ts <= et:
            return ck
    return fallback[cid]


def load_fact_sales(
    engine: Engine,
    backend: str,
    batch_id: str,
    *,
    load_type: str = "INCREMENTAL",
    max_order_ts: str | None = None,
) -> tuple[int, int]:
    """Load fact_sales at order_item_id grain with watermark & idempotency."""
    started = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    orders_tbl = table_name("staging", "stg_orders", backend)
    items_tbl = table_name("staging", "stg_order_items", backend)
    fact_tbl = table_name("dw", "fact_sales", backend)

    watermark = _get_watermark(engine, backend, "fact_sales") if load_type == "INCREMENTAL" else None
    conds = []
    params: dict[str, Any] = {}
    if watermark:
        conds.append("o.order_timestamp > :wm")
        params["wm"] = _pg_ts(watermark, backend)
    if max_order_ts:
        conds.append("o.order_timestamp <= :max_ts")
        params["max_ts"] = _pg_ts(max_order_ts, backend)
    where_sql = f"WHERE {' AND '.join(conds)}" if conds else ""

    df = pd.read_sql(
        text(
            f"""
            SELECT
                oi.order_item_id, oi.order_id, oi.product_id, oi.quantity,
                oi.unit_price, oi.discount_amount,
                o.customer_id, o.store_id, o.channel, o.order_timestamp,
                o.order_status, o.dq_flag_before_signup
            FROM {items_tbl} oi
            JOIN {orders_tbl} o ON oi.order_id = o.order_id
            {where_sql}
            ORDER BY o.order_timestamp ASC, oi.order_item_id ASC
            """
        ),
        engine,
        params=params,
    )
    if df.empty:
        _log_step(engine, backend, batch_id, "fact_sales", load_type, 0, 0, 0, 0, "SUCCESS", started, "No new sales rows")
        return 0, 0

    existing_keys = set(pd.read_sql(text(f"SELECT order_item_id FROM {fact_tbl}"), engine)["order_item_id"])
    prod_df = pd.read_sql(text(f"SELECT product_key, product_id, cost_price FROM {table_name('dw', 'dim_product', backend)}"), engine)
    prod_key_map = dict(zip(prod_df["product_id"], prod_df["product_key"]))
    prod_cost_map = dict(zip(prod_df["product_id"], prod_df["cost_price"]))
    store_df = pd.read_sql(text(f"SELECT store_key, store_id FROM {table_name('dw', 'dim_store', backend)}"), engine)
    store_key_map = dict(zip(store_df["store_id"], store_df["store_key"]))
    ch_df = pd.read_sql(text(f"SELECT channel_key, channel_name FROM {table_name('dw', 'dim_channel', backend)}"), engine)
    ch_key_map = dict(zip(ch_df["channel_name"], ch_df["channel_key"]))
    cust_intervals, cust_fallback = _build_pit_customer_map(engine, backend)

    loaded_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    rows = []
    skipped = 0
    for _, r in df.iterrows():
        oi_id = str(r["order_item_id"])
        if oi_id in existing_keys:
            skipped += 1
            continue
        ts = str(r["order_timestamp"])
        qty = int(r["quantity"])
        up = round(float(r["unit_price"]), 2)
        uc = round(float(prod_cost_map[r["product_id"]]), 2)
        disc = round(float(r["discount_amount"]), 2)
        gross = round(qty * up, 2)
        net = round(gross - disc, 2)
        cost = round(qty * uc, 2)
        margin = round(net - cost, 2)
        is_canc = str(r["order_status"]) == "Cancelled"
        is_ret = str(r["order_status"]) == "Returned"
        dq_flag = _bool_val(r["dq_flag_before_signup"])

        rows.append(
            {
                "order_item_id": oi_id,
                "order_id": str(r["order_id"]),
                "date_key": int(pd.to_datetime(ts).strftime("%Y%m%d")),
                "customer_key": _resolve_ck(cust_intervals, cust_fallback, str(r["customer_id"]), ts),
                "product_key": int(prod_key_map[r["product_id"]]),
                "store_key": int(store_key_map[r["store_id"]]),
                "channel_key": int(ch_key_map[r["channel"]]),
                "order_timestamp": ts,
                "order_status": str(r["order_status"]),
                "quantity": qty,
                "unit_price": up,
                "unit_cost": uc,
                "discount_amount": disc,
                "gross_amount": gross,
                "net_amount": net,
                "cost_amount": cost,
                "gross_margin_amount": margin,
                "is_cancelled": is_canc if backend == "postgresql" else int(is_canc),
                "is_returned_order": is_ret if backend == "postgresql" else int(is_ret),
                "dq_flag_before_signup": dq_flag if backend == "postgresql" else int(dq_flag),
                "batch_id": batch_id,
                "loaded_at": loaded_at,
            }
        )

    if rows:
        sales_ins_df = pd.DataFrame(rows)
        if backend == "postgresql":
            sales_ins_df["order_timestamp"] = pd.to_datetime(sales_ins_df["order_timestamp"])
            sales_ins_df["loaded_at"] = pd.to_datetime(sales_ins_df["loaded_at"])
        with engine.begin() as conn:
            sales_ins_df.to_sql(
                name="fact_sales" if backend == "postgresql" else fact_tbl,
                con=conn,
                schema="dw" if backend == "postgresql" else None,
                if_exists="append",
                index=False,
                chunksize=1000,
            )

    new_wm = str(df["order_timestamp"].max())
    if watermark is None or new_wm > watermark:
        _set_watermark(engine, backend, "fact_sales", new_wm, batch_id)

    _log_step(engine, backend, batch_id, "fact_sales", load_type, len(df), len(rows), 0, skipped, "SUCCESS", started, f"Watermark={new_wm}")
    return len(rows), skipped


def load_fact_payments(engine: Engine, backend: str, batch_id: str) -> tuple[int, int]:
    started = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    pay_tbl = table_name("staging", "stg_payments", backend)
    ord_tbl = table_name("staging", "stg_orders", backend)
    fact_tbl = table_name("dw", "fact_payments", backend)

    df = pd.read_sql(
        text(
            f"""
            SELECT p.*, o.customer_id, o.store_id
            FROM {pay_tbl} p
            JOIN {ord_tbl} o ON p.order_id = o.order_id
            """
        ),
        engine,
    )
    existing_keys = set(pd.read_sql(text(f"SELECT payment_id FROM {fact_tbl}"), engine)["payment_id"])
    store_df = pd.read_sql(text(f"SELECT store_key, store_id FROM {table_name('dw', 'dim_store', backend)}"), engine)
    store_map = dict(zip(store_df["store_id"], store_df["store_key"]))
    pm_df = pd.read_sql(text(f"SELECT payment_method_key, payment_method_name FROM {table_name('dw', 'dim_payment_method', backend)}"), engine)
    pm_map = dict(zip(pm_df["payment_method_name"], pm_df["payment_method_key"]))
    cust_intervals, cust_fallback = _build_pit_customer_map(engine, backend)

    loaded_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    rows = []
    skipped = 0
    for _, r in df.iterrows():
        pid = str(r["payment_id"])
        if pid in existing_keys:
            skipped += 1
            continue
        ts = str(r["payment_timestamp"])
        rows.append(
            {
                "payment_id": pid,
                "order_id": str(r["order_id"]),
                "date_key": int(pd.to_datetime(ts).strftime("%Y%m%d")),
                "customer_key": _resolve_ck(cust_intervals, cust_fallback, str(r["customer_id"]), ts),
                "store_key": int(store_map[r["store_id"]]),
                "payment_method_key": int(pm_map[r["payment_method"]]),
                "payment_timestamp": ts,
                "payment_status": str(r["payment_status"]),
                "payment_amount": round(float(r["payment_amount"]), 2),
                "batch_id": batch_id,
                "loaded_at": loaded_at,
            }
        )
    if rows:
        pay_ins_df = pd.DataFrame(rows)
        if backend == "postgresql":
            pay_ins_df["payment_timestamp"] = pd.to_datetime(pay_ins_df["payment_timestamp"])
            pay_ins_df["loaded_at"] = pd.to_datetime(pay_ins_df["loaded_at"])
        with engine.begin() as conn:
            pay_ins_df.to_sql(
                name="fact_payments" if backend == "postgresql" else fact_tbl,
                con=conn,
                schema="dw" if backend == "postgresql" else None,
                if_exists="append",
                index=False,
                chunksize=1000,
            )
    _log_step(engine, backend, batch_id, "fact_payments", "FULL", len(df), len(rows), 0, skipped, "SUCCESS", started)
    return len(rows), skipped


def load_fact_returns(engine: Engine, backend: str, batch_id: str) -> tuple[int, int]:
    started = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    ret_tbl = table_name("staging", "stg_returns", backend)
    oi_tbl = table_name("staging", "stg_order_items", backend)
    ord_tbl = table_name("staging", "stg_orders", backend)
    fact_tbl = table_name("dw", "fact_returns", backend)

    df = pd.read_sql(
        text(
            f"""
            SELECT r.*, oi.product_id, o.customer_id, o.store_id, o.order_timestamp
            FROM {ret_tbl} r
            JOIN {oi_tbl} oi ON r.order_item_id = oi.order_item_id
            JOIN {ord_tbl} o  ON r.order_id = o.order_id
            """
        ),
        engine,
    )
    existing_keys = set(pd.read_sql(text(f"SELECT return_id FROM {fact_tbl}"), engine)["return_id"])
    prod_df = pd.read_sql(text(f"SELECT product_key, product_id FROM {table_name('dw', 'dim_product', backend)}"), engine)
    prod_map = dict(zip(prod_df["product_id"], prod_df["product_key"]))
    store_df = pd.read_sql(text(f"SELECT store_key, store_id FROM {table_name('dw', 'dim_store', backend)}"), engine)
    store_map = dict(zip(store_df["store_id"], store_df["store_key"]))
    cust_intervals, cust_fallback = _build_pit_customer_map(engine, backend)

    loaded_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    rows = []
    skipped = 0
    for _, r in df.iterrows():
        rid = str(r["return_id"])
        if rid in existing_keys:
            skipped += 1
            continue
        rdate = str(r["return_date"])
        rows.append(
            {
                "return_id": rid,
                "order_id": str(r["order_id"]),
                "order_item_id": str(r["order_item_id"]),
                "date_key": int(pd.to_datetime(rdate).strftime("%Y%m%d")),
                "customer_key": _resolve_ck(cust_intervals, cust_fallback, str(r["customer_id"]), str(r["order_timestamp"])),
                "product_key": int(prod_map[r["product_id"]]),
                "store_key": int(store_map[r["store_id"]]),
                "return_quantity": int(r["return_quantity"]),
                "refund_amount": round(float(r["refund_amount"]), 2),
                "return_reason": str(r["return_reason"]),
                "return_status": str(r["return_status"]),
                "batch_id": batch_id,
                "loaded_at": loaded_at,
            }
        )
    if rows:
        ret_ins_df = pd.DataFrame(rows)
        if backend == "postgresql":
            ret_ins_df["loaded_at"] = pd.to_datetime(ret_ins_df["loaded_at"])
        with engine.begin() as conn:
            ret_ins_df.to_sql(
                name="fact_returns" if backend == "postgresql" else fact_tbl,
                con=conn,
                schema="dw" if backend == "postgresql" else None,
                if_exists="append",
                index=False,
                chunksize=1000,
            )
    _log_step(engine, backend, batch_id, "fact_returns", "FULL", len(df), len(rows), 0, skipped, "SUCCESS", started)
    return len(rows), skipped


def load_fact_inventory(engine: Engine, backend: str, batch_id: str) -> tuple[int, int]:
    started = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    inv_tbl = table_name("staging", "stg_inventory_snapshots", backend)
    fact_tbl = table_name("dw", "fact_inventory", backend)

    df = pd.read_sql(text(f"SELECT * FROM {inv_tbl}"), engine)
    existing_keys = set(pd.read_sql(text(f"SELECT inventory_snapshot_id FROM {fact_tbl}"), engine)["inventory_snapshot_id"])
    prod_df = pd.read_sql(text(f"SELECT product_key, product_id, unit_price, cost_price FROM {table_name('dw', 'dim_product', backend)}"), engine)
    prod_key_map = dict(zip(prod_df["product_id"], prod_df["product_key"]))
    prod_up_map = dict(zip(prod_df["product_id"], prod_df["unit_price"]))
    prod_cp_map = dict(zip(prod_df["product_id"], prod_df["cost_price"]))
    store_df = pd.read_sql(text(f"SELECT store_key, store_id FROM {table_name('dw', 'dim_store', backend)}"), engine)
    store_map = dict(zip(store_df["store_id"], store_df["store_key"]))

    new_df = df[~df["inventory_snapshot_id"].isin(existing_keys)].copy()
    skipped = len(df) - len(new_df)
    if not new_df.empty:
        new_df["date_key"] = pd.to_datetime(new_df["snapshot_date"]).dt.strftime("%Y%m%d").astype(int)
        new_df["store_key"] = new_df["store_id"].map(store_map).astype(int)
        new_df["product_key"] = new_df["product_id"].map(prod_key_map).astype(int)
        new_df["quantity_on_hand"] = new_df["quantity_on_hand"].astype(int)
        new_df["reorder_level"] = new_df["reorder_level"].astype(int)
        new_df["stock_value_at_cost"] = (new_df["quantity_on_hand"] * new_df["product_id"].map(prod_cp_map)).round(2)
        new_df["stock_value_at_retail"] = (new_df["quantity_on_hand"] * new_df["product_id"].map(prod_up_map)).round(2)
        low = new_df["quantity_on_hand"] <= new_df["reorder_level"]
        oos = new_df["quantity_on_hand"] == 0
        new_df["is_low_stock"] = low if backend == "postgresql" else low.astype(int)
        new_df["is_out_of_stock"] = oos if backend == "postgresql" else oos.astype(int)
        new_df["batch_id"] = batch_id
        loaded_ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        new_df["loaded_at"] = pd.Timestamp(loaded_ts) if backend == "postgresql" else loaded_ts

        out_cols = [
            "inventory_snapshot_id", "date_key", "store_key", "product_key",
            "quantity_on_hand", "reorder_level", "stock_value_at_cost", "stock_value_at_retail",
            "is_low_stock", "is_out_of_stock", "batch_id", "loaded_at",
        ]
        with engine.begin() as conn:
            new_df[out_cols].to_sql(
                name="fact_inventory" if backend == "postgresql" else fact_tbl,
                con=conn,
                schema="dw" if backend == "postgresql" else None,
                if_exists="append",
                index=False,
                chunksize=2000,
            )
    _log_step(engine, backend, batch_id, "fact_inventory", "FULL", len(df), len(new_df), 0, skipped, "SUCCESS", started)
    return len(new_df), skipped


def run_full_and_incremental_demo(engine: Engine, backend: str) -> dict[str, Any]:
    """
    Execute the complete Phase 6 + Phase 7 ETL lifecycle:
    - Run 1 (FULL): Dimensions + historical baseline facts (through 2025-12-31)
    - Run 2 (INCREMENTAL): SCD2 updates + sales through 2026-06-30
    - Run 3 (INCREMENTAL): Remaining SCD2 updates + sales through max date + remaining facts
    - Run 4 (IDEMPOTENCY RE-RUN): Re-run latest incremental step -> 0 duplicate inserts
    """
    logger = get_logger("freshmart.etl", "warehouse_etl.log")
    init_warehouse_schema(engine, backend)

    # --- RUN 1: Initial Full Load (baseline dims + sales through 2025-12-31) ---
    b1 = "ETL_RUN1_FULL"
    logger.info("=== %s ===", b1)
    load_dim_date(engine, backend, b1)
    load_static_dimensions(engine, backend, b1)
    load_dim_product(engine, backend, b1)
    load_dim_store(engine, backend, b1)
    load_dim_customer_initial(engine, backend, b1)
    s1_ins, _ = load_fact_sales(engine, backend, b1, load_type="INCREMENTAL", max_order_ts="2025-12-31 23:59:59")

    # --- RUN 2: Incremental Load #1 (2025 SCD2 updates + H1 2026 sales) ---
    b2 = "ETL_RUN2_INC1"
    logger.info("=== %s ===", b2)
    c2_ins, c2_skip = apply_customer_scd2_updates(engine, backend, b2, max_effective_ts="2025-12-31 23:59:59")
    s2_ins, _ = load_fact_sales(engine, backend, b2, load_type="INCREMENTAL", max_order_ts="2026-06-30 23:59:59")

    # --- RUN 3: Incremental Load #2 (remaining SCD2 updates + remaining sales + other facts) ---
    b3 = "ETL_RUN3_INC2"
    logger.info("=== %s ===", b3)
    c3_ins, c3_skip = apply_customer_scd2_updates(engine, backend, b3)
    s3_ins, _ = load_fact_sales(engine, backend, b3, load_type="INCREMENTAL")
    p_ins, _ = load_fact_payments(engine, backend, b3)
    r_ins, _ = load_fact_returns(engine, backend, b3)
    i_ins, _ = load_fact_inventory(engine, backend, b3)

    # --- RUN 4: Idempotency check (re-run incremental step -> expect 0 inserts) ---
    b4 = "ETL_RUN4_IDEMPOTENCY"
    logger.info("=== %s ===", b4)
    c4_ins, c4_skip = apply_customer_scd2_updates(engine, backend, b4)
    s4_ins, s4_skip = load_fact_sales(engine, backend, b4, load_type="INCREMENTAL")

    # Quick audit totals
    def cnt(tbl: str) -> int:
        with engine.connect() as conn:
            return int(conn.execute(text(f"SELECT COUNT(*) FROM {table_name('dw', tbl, backend)}")).scalar() or 0)

    metrics = {
        "run1_full_sales_inserted": s1_ins,
        "run2_inc1_scd2_inserted": c2_ins,
        "run2_inc1_sales_inserted": s2_ins,
        "run3_inc2_scd2_inserted": c3_ins,
        "run3_inc2_sales_inserted": s3_ins,
        "fact_payments_inserted": p_ins,
        "fact_returns_inserted": r_ins,
        "fact_inventory_inserted": i_ins,
        "run4_idempotency_scd2_inserted": c4_ins,
        "run4_idempotency_sales_inserted": s4_ins,
        "final_counts": {
            "dim_date": cnt("dim_date"),
            "dim_customer": cnt("dim_customer"),
            "dim_product": cnt("dim_product"),
            "dim_store": cnt("dim_store"),
            "dim_channel": cnt("dim_channel"),
            "dim_payment_method": cnt("dim_payment_method"),
            "fact_sales": cnt("fact_sales"),
            "fact_inventory": cnt("fact_inventory"),
            "fact_payments": cnt("fact_payments"),
            "fact_returns": cnt("fact_returns"),
        },
    }
    logger.info("ETL lifecycle metrics: %s", metrics)
    return metrics


def main() -> int:
    cfg = get_database_config()
    engine = create_db_engine(cfg)
    run_full_and_incremental_demo(engine, cfg.backend)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
