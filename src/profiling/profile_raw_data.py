"""
FreshMart Enterprise Retail Data Warehouse
Phase 1: Raw Data Profiling & Quality Discovery

This script performs comprehensive, read-only profiling on all ten raw CSV
datasets in ``data/raw/`` without modifying any source file.

Checks implemented:
1. Structural profiling (rows, columns, file size, memory usage, headers)
2. Data type inspection (inferred dtypes, sample values, date/numeric checks)
3. Null and sentinel-value analysis (nulls, blank strings, placeholder tokens)
4. Duplicate detection (exact full-row duplicates and composite-key duplicates)
5. Primary-key validation (non-null, uniqueness, count of violations)
6. Numerical profiling (min, max, mean, median, std, quartiles, zeros, negatives)
7. Relationship (foreign-key) validation across all 12 documented relationships
8. Business-rule validation tailored to FreshMart retail domain logic

Outputs:
- Human-readable Markdown report: ``docs/profiling_report.md``
- Machine-readable JSON summary:   ``docs/profiling_summary.json``
- Execution log:                   ``logs/profiling.log``
"""

from __future__ import annotations

import json
import logging
import re
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

# ---------------------------------------------------------------------------
# Path Configuration (relative to repository root so it works from anywhere)
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DATA_DIR = PROJECT_ROOT / "data" / "raw"
DOCS_DIR = PROJECT_ROOT / "docs"
LOGS_DIR = PROJECT_ROOT / "logs"

MARKDOWN_REPORT_PATH = DOCS_DIR / "profiling_report.md"
JSON_REPORT_PATH = DOCS_DIR / "profiling_summary.json"
LOG_FILE_PATH = LOGS_DIR / "profiling.log"

# ---------------------------------------------------------------------------
# Dataset Metadata (Primary Keys, Composite Keys, Expected Date Columns)
# ---------------------------------------------------------------------------
DATASET_CONFIG: dict[str, dict[str, Any]] = {
    "customers": {
        "file": "customers.csv",
        "primary_key": "customer_id",
        "natural_unique_keys": [["email"]],
        "date_cols": ["date_of_birth", "signup_date"],
        "categorical_cols": ["gender", "state", "loyalty_tier"],
    },
    "customer_updates": {
        "file": "customer_updates.csv",
        "primary_key": "update_id",
        "natural_unique_keys": [],
        "date_cols": ["effective_timestamp"],
        "categorical_cols": ["attribute_name", "change_source"],
    },
    "products": {
        "file": "products.csv",
        "primary_key": "product_id",
        "natural_unique_keys": [["product_name"]],
        "date_cols": [],
        "categorical_cols": ["category", "brand", "is_active"],
    },
    "stores": {
        "file": "stores.csv",
        "primary_key": "store_id",
        "natural_unique_keys": [["store_name"]],
        "date_cols": ["opened_date"],
        "categorical_cols": ["state", "store_type"],
    },
    "orders": {
        "file": "orders.csv",
        "primary_key": "order_id",
        "natural_unique_keys": [],
        "date_cols": ["order_timestamp"],
        "categorical_cols": ["channel", "order_status"],
    },
    "order_items": {
        "file": "order_items.csv",
        "primary_key": "order_item_id",
        "natural_unique_keys": [["order_id", "product_id"]],
        "date_cols": [],
        "categorical_cols": [],
    },
    "payments": {
        "file": "payments.csv",
        "primary_key": "payment_id",
        "natural_unique_keys": [["order_id"]],
        "date_cols": ["payment_timestamp"],
        "categorical_cols": ["payment_method", "payment_status"],
    },
    "returns": {
        "file": "returns.csv",
        "primary_key": "return_id",
        "natural_unique_keys": [],
        "date_cols": ["return_date"],
        "categorical_cols": ["return_reason", "return_status"],
    },
    "inventory_snapshots": {
        "file": "inventory_snapshots.csv",
        "primary_key": "inventory_snapshot_id",
        "natural_unique_keys": [["snapshot_date", "store_id", "product_id"]],
        "date_cols": ["snapshot_date"],
        "categorical_cols": [],
    },
    "web_events": {
        "file": "web_events.csv",
        "primary_key": "event_id",
        "natural_unique_keys": [],
        "date_cols": ["event_timestamp"],
        "categorical_cols": ["event_type", "device_type", "source"],
    },
}

# All 12 documented foreign-key relationships from README.md
FOREIGN_KEYS: list[dict[str, Any]] = [
    {"child": "orders", "child_col": "customer_id", "parent": "customers", "parent_col": "customer_id", "nullable": False},
    {"child": "orders", "child_col": "store_id", "parent": "stores", "parent_col": "store_id", "nullable": False},
    {"child": "order_items", "child_col": "order_id", "parent": "orders", "parent_col": "order_id", "nullable": False},
    {"child": "order_items", "child_col": "product_id", "parent": "products", "parent_col": "product_id", "nullable": False},
    {"child": "payments", "child_col": "order_id", "parent": "orders", "parent_col": "order_id", "nullable": False},
    {"child": "returns", "child_col": "order_id", "parent": "orders", "parent_col": "order_id", "nullable": False},
    {"child": "returns", "child_col": "order_item_id", "parent": "order_items", "parent_col": "order_item_id", "nullable": False},
    {"child": "customer_updates", "child_col": "customer_id", "parent": "customers", "parent_col": "customer_id", "nullable": False},
    {"child": "inventory_snapshots", "child_col": "store_id", "parent": "stores", "parent_col": "store_id", "nullable": False},
    {"child": "inventory_snapshots", "child_col": "product_id", "parent": "products", "parent_col": "product_id", "nullable": False},
    {"child": "web_events", "child_col": "customer_id", "parent": "customers", "parent_col": "customer_id", "nullable": True},
    {"child": "web_events", "child_col": "product_id", "parent": "products", "parent_col": "product_id", "nullable": True},
]

SENTINEL_STRINGS = {"null", "none", "n/a", "na", "nan", "-", "unknown", ""}
EMAIL_REGEX = re.compile(r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$")
PHONE_REGEX = re.compile(r"^\d{10}$")


# ---------------------------------------------------------------------------
# Logging Setup
# ---------------------------------------------------------------------------
def setup_logging() -> logging.Logger:
    """Configure console and file logging."""
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("freshmart.profiling")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)-8s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    file_handler = logging.FileHandler(LOG_FILE_PATH, mode="w", encoding="utf-8")
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)

    return logger


# ---------------------------------------------------------------------------
# Helper Functions
# ---------------------------------------------------------------------------
def load_raw_datasets(logger: logging.Logger) -> tuple[dict[str, pd.DataFrame], dict[str, dict[str, Any]]]:
    """Load all configured CSV files in read-only mode, keeping file stats."""
    if not RAW_DATA_DIR.exists():
        raise FileNotFoundError(f"Raw data directory not found: {RAW_DATA_DIR}")

    datasets: dict[str, pd.DataFrame] = {}
    file_stats: dict[str, dict[str, Any]] = {}

    for name, cfg in DATASET_CONFIG.items():
        path = RAW_DATA_DIR / cfg["file"]
        if not path.exists():
            raise FileNotFoundError(f"Missing expected dataset file: {path}")

        size_bytes = path.stat().st_size
        df = pd.read_csv(path, encoding="utf-8")
        datasets[name] = df
        file_stats[name] = {
            "file_name": cfg["file"],
            "file_size_kb": round(size_bytes / 1024, 2),
            "memory_usage_kb": round(df.memory_usage(deep=True).sum() / 1024, 2),
        }
        logger.info("Loaded %-20s | rows=%6d | cols=%2d | size=%.1f KB", name, len(df), len(df.columns), size_bytes / 1024)

    return datasets, file_stats


def _safe_float(value: Any) -> float | None:
    if value is None or (isinstance(value, float) and np.isnan(value)):
        return None
    return round(float(value), 4)


def profile_single_dataset(
    name: str,
    df: pd.DataFrame,
    cfg: dict[str, Any],
    stats: dict[str, Any],
) -> dict[str, Any]:
    """Run structural, dtype, null, duplicate, PK, date, categorical, and numeric profiling."""
    row_count = int(len(df))
    pk_col = cfg["primary_key"]

    # 1. Column & null profiling
    columns_profile: list[dict[str, Any]] = []
    for col in df.columns:
        series = df[col]
        null_count = int(series.isna().sum())
        null_pct = round((null_count / row_count) * 100, 2) if row_count else 0.0
        distinct_count = int(series.nunique(dropna=True))

        sentinel_count = 0
        whitespace_count = 0
        if pd.api.types.is_object_dtype(series) or pd.api.types.is_string_dtype(series):
            non_null_str = series.dropna().astype(str)
            sentinel_count = int(non_null_str.str.strip().str.lower().isin(SENTINEL_STRINGS).sum())
            whitespace_count = int((non_null_str != non_null_str.str.strip()).sum())

        sample_values = [str(v) for v in series.dropna().head(3).tolist()]
        columns_profile.append(
            {
                "column": col,
                "dtype": str(series.dtype),
                "null_count": null_count,
                "null_pct": null_pct,
                "distinct_count": distinct_count,
                "sentinel_count": sentinel_count,
                "leading_trailing_ws_count": whitespace_count,
                "sample_values": sample_values,
            }
        )

    # 2. Exact full-row duplicates
    exact_dup_rows = int(df.duplicated().sum())

    # 3. Primary-key validation
    pk_exists = pk_col in df.columns
    if pk_exists:
        pk_nulls = int(df[pk_col].isna().sum())
        pk_duplicates = int(df[pk_col].duplicated(keep=False).sum())
        pk_distinct = int(df[pk_col].nunique(dropna=True))
        pk_valid = pk_nulls == 0 and pk_duplicates == 0 and pk_distinct == row_count
    else:
        pk_nulls = row_count
        pk_duplicates = 0
        pk_distinct = 0
        pk_valid = False

    # 4. Natural/composite unique key checks
    natural_key_checks: list[dict[str, Any]] = []
    for key_cols in cfg.get("natural_unique_keys", []):
        if all(c in df.columns for c in key_cols):
            dup_count = int(df.duplicated(subset=key_cols, keep=False).sum())
            natural_key_checks.append(
                {
                    "columns": key_cols,
                    "duplicate_rows_involved": dup_count,
                    "is_unique": dup_count == 0,
                }
            )

    # 5. Date profiling
    date_profile: list[dict[str, Any]] = []
    for dcol in cfg.get("date_cols", []):
        if dcol in df.columns:
            parsed = pd.to_datetime(df[dcol], errors="coerce")
            invalid_dates = int((parsed.isna() & df[dcol].notna()).sum())
            date_profile.append(
                {
                    "column": dcol,
                    "invalid_count": invalid_dates,
                    "min_date": str(parsed.min()) if parsed.notna().any() else None,
                    "max_date": str(parsed.max()) if parsed.notna().any() else None,
                }
            )

    # 6. Numerical profiling (exclude bool)
    numeric_profile: list[dict[str, Any]] = []
    for col in df.select_dtypes(include=[np.number]).columns:
        s = df[col]
        numeric_profile.append(
            {
                "column": col,
                "min": _safe_float(s.min()),
                "p25": _safe_float(s.quantile(0.25)),
                "median": _safe_float(s.median()),
                "mean": _safe_float(s.mean()),
                "p75": _safe_float(s.quantile(0.75)),
                "max": _safe_float(s.max()),
                "std": _safe_float(s.std()),
                "zero_count": int((s == 0).sum()),
                "negative_count": int((s < 0).sum()),
            }
        )

    # 7. Categorical value distributions
    categorical_profile: dict[str, dict[str, int]] = {}
    for ccol in cfg.get("categorical_cols", []):
        if ccol in df.columns:
            vc = df[ccol].astype("string").fillna("<NULL>").value_counts().head(15)
            categorical_profile[ccol] = {str(k): int(v) for k, v in vc.items()}

    return {
        "dataset": name,
        "file_name": stats["file_name"],
        "file_size_kb": stats["file_size_kb"],
        "memory_usage_kb": stats["memory_usage_kb"],
        "row_count": row_count,
        "column_count": int(len(df.columns)),
        "columns": columns_profile,
        "exact_duplicate_rows": exact_dup_rows,
        "primary_key": {
            "column": pk_col,
            "exists": pk_exists,
            "null_count": pk_nulls,
            "duplicate_rows_involved": pk_duplicates,
            "distinct_count": pk_distinct,
            "is_valid": pk_valid,
        },
        "natural_key_checks": natural_key_checks,
        "date_profile": date_profile,
        "numeric_profile": numeric_profile,
        "categorical_profile": categorical_profile,
    }


def validate_relationships(datasets: dict[str, pd.DataFrame]) -> list[dict[str, Any]]:
    """Validate all documented foreign-key relationships."""
    results: list[dict[str, Any]] = []
    for fk in FOREIGN_KEYS:
        child_df = datasets[fk["child"]]
        parent_df = datasets[fk["parent"]]
        child_series = child_df[fk["child_col"]]
        parent_keys = set(parent_df[fk["parent_col"]].dropna().unique())

        null_count = int(child_series.isna().sum())
        non_null_values = child_series.dropna()
        orphan_mask = ~non_null_values.isin(parent_keys)
        orphan_count = int(orphan_mask.sum())

        status = "PASS"
        if orphan_count > 0 or (not fk["nullable"] and null_count > 0):
            status = "FAIL"

        results.append(
            {
                "relationship": f"{fk['child']}.{fk['child_col']} -> {fk['parent']}.{fk['parent_col']}",
                "nullable": fk["nullable"],
                "total_rows": int(len(child_df)),
                "null_fk_count": null_count,
                "orphan_count": orphan_count,
                "orphan_samples": non_null_values[orphan_mask].head(5).astype(str).tolist(),
                "status": status,
            }
        )
    return results


def _rule_entry(dataset: str, rule: str, violation_count: int, severity: str = "ERROR", notes: str = "") -> dict[str, Any]:
    if violation_count == 0:
        status = "PASS"
    elif severity == "INFO":
        status = "INFO"
    elif severity == "WARNING":
        status = "WARNING"
    else:
        status = "FAIL"
    return {
        "dataset": dataset,
        "rule": rule,
        "violation_count": int(violation_count),
        "severity": severity,
        "status": status,
        "notes": notes,
    }


def validate_business_rules(datasets: dict[str, pd.DataFrame]) -> list[dict[str, Any]]:
    """Validate domain-specific retail business rules across all 10 datasets."""
    rules: list[dict[str, Any]] = []

    customers = datasets["customers"].copy()
    customer_updates = datasets["customer_updates"].copy()
    products = datasets["products"].copy()
    stores = datasets["stores"].copy()
    orders = datasets["orders"].copy()
    order_items = datasets["order_items"].copy()
    payments = datasets["payments"].copy()
    returns = datasets["returns"].copy()
    inventory = datasets["inventory_snapshots"].copy()
    web_events = datasets["web_events"].copy()

    # Parse dates safely for comparisons
    customers["dob_dt"] = pd.to_datetime(customers["date_of_birth"], errors="coerce")
    customers["signup_dt"] = pd.to_datetime(customers["signup_date"], errors="coerce")
    customer_updates["eff_dt"] = pd.to_datetime(customer_updates["effective_timestamp"], errors="coerce")
    stores["opened_dt"] = pd.to_datetime(stores["opened_date"], errors="coerce")
    orders["order_dt"] = pd.to_datetime(orders["order_timestamp"], errors="coerce")
    payments["pay_dt"] = pd.to_datetime(payments["payment_timestamp"], errors="coerce")
    returns["return_dt"] = pd.to_datetime(returns["return_date"], errors="coerce")
    inventory["snap_dt"] = pd.to_datetime(inventory["snapshot_date"], errors="coerce")
    web_events["event_dt"] = pd.to_datetime(web_events["event_timestamp"], errors="coerce")

    # --- CUSTOMERS ---
    bad_email = int((~customers["email"].astype(str).str.match(EMAIL_REGEX)).sum())
    rules.append(_rule_entry("customers", "Valid email format", bad_email))

    bad_phone = int((~customers["phone"].astype(str).str.match(PHONE_REGEX)).sum())
    rules.append(_rule_entry("customers", "Phone is 10 numeric digits", bad_phone))

    dob_after_signup = int((customers["dob_dt"] >= customers["signup_dt"]).sum())
    rules.append(_rule_entry("customers", "date_of_birth < signup_date", dob_after_signup))

    underage = int(((customers["signup_dt"] - customers["dob_dt"]).dt.days / 365.25 < 13).sum())
    rules.append(_rule_entry("customers", "Customer age at signup >= 13 years", underage, "WARNING"))

    # --- CUSTOMER UPDATES (SCD Type 2 source) ---
    same_old_new = int((customer_updates["old_value"].astype(str) == customer_updates["new_value"].astype(str)).sum())
    rules.append(_rule_entry("customer_updates", "old_value != new_value", same_old_new, "WARNING"))

    cu_joined = customer_updates.merge(customers[["customer_id", "signup_dt"]], on="customer_id", how="left")
    cu_before_signup = int((cu_joined["eff_dt"] < cu_joined["signup_dt"]).sum())
    rules.append(_rule_entry("customer_updates", "effective_timestamp >= customer.signup_date", cu_before_signup, "WARNING",
                             "Synthetic update events may precede signup_date; inspect before SCD2."))

    # Check if customer_updates match current values in customers (informational for SCD design)
    attr_mismatches = 0
    for _, row in customer_updates.iterrows():
        attr = row["attribute_name"]
        if attr in customers.columns:
            curr_vals = customers.loc[customers["customer_id"] == row["customer_id"], attr]
            if not curr_vals.empty and str(curr_vals.iloc[0]) != str(row["old_value"]):
                attr_mismatches += 1
    rules.append(_rule_entry("customer_updates", "old_value matches baseline customers attribute (single-step check)",
                             attr_mismatches, "INFO",
                             "Multiple sequential updates per customer naturally cause subsequent old_values to differ from baseline."))

    # --- PRODUCTS ---
    rules.append(_rule_entry("products", "unit_price > 0", int((products["unit_price"] <= 0).sum())))
    rules.append(_rule_entry("products", "cost_price > 0", int((products["cost_price"] <= 0).sum())))
    rules.append(_rule_entry("products", "unit_price >= cost_price (non-negative margin)",
                             int((products["unit_price"] < products["cost_price"]).sum()), "WARNING"))
    rules.append(_rule_entry("products", "reorder_level >= 0", int((products["reorder_level"] < 0).sum())))

    # --- STORES ---
    future_open = int((stores["opened_dt"] > pd.Timestamp.today()).sum())
    rules.append(_rule_entry("stores", "opened_date not in future", future_open, "WARNING"))

    # --- ORDERS ---
    ord_cust = orders.merge(customers[["customer_id", "signup_dt"]], on="customer_id", how="left")
    ord_before_signup = int((ord_cust["order_dt"].dt.normalize() < ord_cust["signup_dt"].dt.normalize()).sum())
    rules.append(_rule_entry("orders", "order_timestamp >= customer.signup_date", ord_before_signup, "WARNING",
                             "Common synthetic-data quirk when dates are sampled independently."))

    ord_store = orders.merge(stores[["store_id", "opened_dt"]], on="store_id", how="left")
    ord_before_open = int((ord_store["order_dt"].dt.normalize() < ord_store["opened_dt"].dt.normalize()).sum())
    rules.append(_rule_entry("orders", "order_timestamp >= store.opened_date", ord_before_open, "WARNING",
                             "Check whether orders exist before a store opened."))

    # --- ORDER ITEMS ---
    order_items["gross_line_amount"] = order_items["quantity"] * order_items["unit_price"]
    order_items["net_line_amount"] = order_items["gross_line_amount"] - order_items["discount_amount"]

    rules.append(_rule_entry("order_items", "quantity > 0", int((order_items["quantity"] <= 0).sum())))
    rules.append(_rule_entry("order_items", "unit_price > 0", int((order_items["unit_price"] <= 0).sum())))
    rules.append(_rule_entry("order_items", "discount_amount >= 0", int((order_items["discount_amount"] < 0).sum())))
    rules.append(_rule_entry("order_items", "discount_amount <= quantity * unit_price",
                             int((order_items["discount_amount"] > order_items["gross_line_amount"] + 0.01).sum())))

    oi_prod = order_items.merge(products[["product_id", "unit_price"]], on="product_id", suffixes=("_oi", "_prod"), how="left")
    price_diff = int(((oi_prod["unit_price_oi"] - oi_prod["unit_price_prod"]).abs() > 0.01).sum())
    rules.append(_rule_entry("order_items", "order_items.unit_price matches products.unit_price",
                             price_diff, "INFO",
                             "Differences may reflect historical price changes or promotions."))

    # Orders with zero order_items
    orders_with_items = set(order_items["order_id"].unique())
    orders_without_items = int((~orders["order_id"].isin(orders_with_items)).sum())
    rules.append(_rule_entry("orders", "Every order has at least 1 order_item", orders_without_items))

    # --- PAYMENTS ---
    rules.append(_rule_entry("payments", "payment_amount >= 0", int((payments["payment_amount"] < 0).sum())))

    order_totals = order_items.groupby("order_id", as_index=False)["net_line_amount"].sum()
    pay_recon = payments.merge(order_totals, on="order_id", how="left")
    pay_recon["diff"] = (pay_recon["payment_amount"] - pay_recon["net_line_amount"]).abs()
    recon_mismatches = int((pay_recon["diff"] > 0.05).sum())
    max_diff = float(pay_recon["diff"].max()) if len(pay_recon) else 0.0
    rules.append(_rule_entry("payments", "payment_amount matches sum(order_items net_line_amount) within 0.05",
                             recon_mismatches, "WARNING",
                             f"Max absolute difference: {max_diff:.2f}"))

    pay_ord = payments.merge(orders[["order_id", "order_status", "order_dt"]], on="order_id", how="left")
    pay_before_order = int((pay_ord["pay_dt"] < pay_ord["order_dt"]).sum())
    rules.append(_rule_entry("payments", "payment_timestamp >= order_timestamp", pay_before_order, "WARNING"))

    cancelled_paid = int(((pay_ord["order_status"] == "Cancelled") & (pay_ord["payment_status"] == "Paid")).sum())
    rules.append(_rule_entry("payments", "Cancelled orders with payment_status = Paid",
                             cancelled_paid, "INFO",
                             "Important business-logic finding for revenue recognition & refund analysis."))

    # --- RETURNS ---
    ret_oi = returns.merge(
        order_items[["order_item_id", "order_id", "quantity", "net_line_amount"]],
        on="order_item_id",
        suffixes=("_ret", "_oi"),
        how="left",
    ).merge(orders[["order_id", "order_dt"]], left_on="order_id_ret", right_on="order_id", how="left")

    rules.append(_rule_entry("returns", "return_quantity > 0", int((returns["return_quantity"] <= 0).sum())))
    rules.append(_rule_entry("returns", "refund_amount >= 0", int((returns["refund_amount"] < 0).sum())))
    rules.append(_rule_entry("returns", "returns.order_id matches order_items.order_id",
                             int((ret_oi["order_id_ret"] != ret_oi["order_id_oi"]).sum())))
    rules.append(_rule_entry("returns", "return_quantity <= order_items.quantity",
                             int((ret_oi["return_quantity"] > ret_oi["quantity"]).sum())))
    rules.append(_rule_entry("returns", "refund_amount <= order_items net_line_amount",
                             int((ret_oi["refund_amount"] > ret_oi["net_line_amount"] + 0.05).sum()), "WARNING"))
    rules.append(_rule_entry("returns", "return_date >= order_timestamp date",
                             int((ret_oi["return_dt"].dt.normalize() < ret_oi["order_dt"].dt.normalize()).sum()), "WARNING"))

    # Duplicate returns against the same order_item_id
    dup_ret_item = int(returns["order_item_id"].duplicated(keep=False).sum())
    rules.append(_rule_entry("returns", "Multiple return rows for same order_item_id",
                             dup_ret_item, "INFO",
                             "Check cumulative return_quantity if multiple partial returns exist."))

    # --- INVENTORY SNAPSHOTS ---
    rules.append(_rule_entry("inventory_snapshots", "quantity_on_hand >= 0", int((inventory["quantity_on_hand"] < 0).sum())))
    rules.append(_rule_entry("inventory_snapshots", "reorder_level >= 0", int((inventory["reorder_level"] < 0).sum())))

    low_stock = int((inventory["quantity_on_hand"] <= inventory["reorder_level"]).sum())
    zero_stock = int((inventory["quantity_on_hand"] == 0).sum())
    rules.append(_rule_entry("inventory_snapshots", "Low-stock snapshots (quantity_on_hand <= reorder_level)",
                             low_stock, "INFO",
                             f"Zero-stock snapshots: {zero_stock}; Total snapshots: {len(inventory)}"))

    snap_dates = sorted(inventory["snap_dt"].dropna().unique())
    expected_grid = len(snap_dates) * len(stores) * len(products)
    grid_gap = expected_grid - len(inventory)
    rules.append(_rule_entry("inventory_snapshots", "Complete snapshot grid (dates x stores x products)",
                             abs(grid_gap), "INFO" if grid_gap == 0 else "WARNING",
                             f"Dates={len(snap_dates)}, Stores={len(stores)}, Products={len(products)}, Expected={expected_grid}, Actual={len(inventory)}"))

    # --- WEB EVENTS ---
    anon_events = int(web_events["customer_id"].isna().sum())
    anon_pct = (anon_events / len(web_events) * 100) if len(web_events) else 0.0
    rules.append(_rule_entry("web_events", "Anonymous web events (null customer_id)",
                             anon_events, "INFO",
                             f"{anon_pct:.2f}% of web events are anonymous (expected nullable FK)."))

    null_prod_events = int(web_events["product_id"].isna().sum())
    null_prod_pct = (null_prod_events / len(web_events) * 100) if len(web_events) else 0.0
    rules.append(_rule_entry("web_events", "Web events without product_id",
                             null_prod_events, "INFO",
                             f"{null_prod_pct:.2f}% of web events have no product_id (expected nullable FK)."))

    return rules


def build_markdown_report(summary: dict[str, Any]) -> str:
    """Render consolidated Markdown profiling report from structured summary JSON."""
    lines: list[str] = []
    lines.append("# FreshMart Retail Data Warehouse — Phase 1 Profiling Report")
    lines.append("")
    lines.append(f"- **Generated at:** {summary['generated_at']}")
    lines.append(f"- **Source directory:** `{summary['source_dir']}` (read-only)")
    lines.append(f"- **Datasets profiled:** {summary['totals']['datasets']}")
    lines.append(f"- **Total rows across all CSVs:** {summary['totals']['total_rows']:,}")
    lines.append(f"- **Total raw size:** {summary['totals']['total_size_kb']:,.2f} KB")
    lines.append("")

    # 1. Executive Overview Table
    lines.append("## 1. Structural Overview")
    lines.append("")
    lines.append("| Dataset | File | Rows | Cols | File Size (KB) | Memory (KB) | Primary Key | PK Valid | Exact Dup Rows |")
    lines.append("|---|---|---:|---:|---:|---:|---|---|---:|")
    for p in summary["dataset_profiles"]:
        pk = p["primary_key"]
        pk_status = "PASS" if pk["is_valid"] else "FAIL"
        lines.append(
            f"| `{p['dataset']}` | `{p['file_name']}` | {p['row_count']:,} | {p['column_count']} | "
            f"{p['file_size_kb']:,.1f} | {p['memory_usage_kb']:,.1f} | `{pk['column']}` | **{pk_status}** | {p['exact_duplicate_rows']} |"
        )
    lines.append("")

    # 2. Natural / Composite Unique Key Checks
    lines.append("## 2. Candidate / Natural Key Uniqueness Checks")
    lines.append("")
    lines.append("| Dataset | Key Columns | Duplicate Rows Involved | Unique |")
    lines.append("|---|---|---:|---|")
    for p in summary["dataset_profiles"]:
        for nk in p["natural_key_checks"]:
            cols = ", ".join(f"`{c}`" for c in nk["columns"])
            lines.append(
                f"| `{p['dataset']}` | {cols} | {nk['duplicate_rows_involved']} | **{'PASS' if nk['is_unique'] else 'FAIL'}** |"
            )
    lines.append("")

    # 3. Foreign-Key Relationship Validation
    lines.append("## 3. Relationship (Foreign-Key) Validation")
    lines.append("")
    lines.append("| Relationship | Nullable | Total Rows | Null FKs | Orphan Count | Status |")
    lines.append("|---|---|---:|---:|---:|---|")
    for r in summary["relationships"]:
        lines.append(
            f"| `{r['relationship']}` | {'Yes' if r['nullable'] else 'No'} | {r['total_rows']:,} | "
            f"{r['null_fk_count']:,} | {r['orphan_count']:,} | **{r['status']}** |"
        )
    lines.append("")

    # 4. Business-Rule Validation
    lines.append("## 4. Business-Rule Validation")
    lines.append("")
    lines.append("| Dataset | Rule | Count | Severity | Status | Notes |")
    lines.append("|---|---|---:|---|---|---|")
    for br in summary["business_rules"]:
        notes = br["notes"] if br["notes"] else "—"
        lines.append(
            f"| `{br['dataset']}` | {br['rule']} | {br['violation_count']:,} | {br['severity']} | **{br['status']}** | {notes} |"
        )
    lines.append("")

    # 5. Per-Dataset Detail
    lines.append("## 5. Detailed Dataset Profiles")
    lines.append("")
    for p in summary["dataset_profiles"]:
        lines.append(f"### 5.{summary['dataset_profiles'].index(p) + 1} `{p['dataset']}` (`{p['file_name']}`)")
        lines.append("")
        lines.append("#### Columns, Types & Null Analysis")
        lines.append("")
        lines.append("| Column | Dtype | Nulls | Null % | Distinct | Sentinels | Lead/Trail Spaces | Sample Values |")
        lines.append("|---|---|---:|---:|---:|---:|---:|---|")
        for c in p["columns"]:
            samples = ", ".join(c["sample_values"]).replace("|", "\\|")
            lines.append(
                f"| `{c['column']}` | `{c['dtype']}` | {c['null_count']:,} | {c['null_pct']:.2f}% | "
                f"{c['distinct_count']:,} | {c['sentinel_count']:,} | {c['leading_trailing_ws_count']:,} | `{samples}` |"
            )
        lines.append("")

        if p["date_profile"]:
            lines.append("#### Date / Timestamp Ranges")
            lines.append("")
            lines.append("| Column | Invalid Dates | Min Date | Max Date |")
            lines.append("|---|---:|---|---|")
            for d in p["date_profile"]:
                lines.append(f"| `{d['column']}` | {d['invalid_count']} | {d['min_date']} | {d['max_date']} |")
            lines.append("")

        if p["numeric_profile"]:
            lines.append("#### Numerical Profiling")
            lines.append("")
            lines.append("| Column | Min | P25 | Median | Mean | P75 | Max | Std | Zeros | Negatives |")
            lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
            for n in p["numeric_profile"]:
                lines.append(
                    f"| `{n['column']}` | {n['min']} | {n['p25']} | {n['median']} | {n['mean']} | "
                    f"{n['p75']} | {n['max']} | {n['std']} | {n['zero_count']:,} | {n['negative_count']:,} |"
                )
            lines.append("")

        if p["categorical_profile"]:
            lines.append("#### Categorical Distributions (Top 15)")
            lines.append("")
            for col, dist in p["categorical_profile"].items():
                formatted = ", ".join(f"`{k}`: {v:,}" for k, v in dist.items())
                lines.append(f"- **`{col}`:** {formatted}")
            lines.append("")

    return "\n".join(lines)


def main() -> int:
    """Execute complete Phase 1 raw data profiling pipeline."""
    logger = setup_logging()
    logger.info("Starting FreshMart Phase 1 Raw Data Profiling")
    logger.info("Project root: %s", PROJECT_ROOT)

    datasets, file_stats = load_raw_datasets(logger)

    dataset_profiles: list[dict[str, Any]] = []
    for name, cfg in DATASET_CONFIG.items():
        logger.info("Profiling dataset: %s", name)
        profile = profile_single_dataset(name, datasets[name], cfg, file_stats[name])
        dataset_profiles.append(profile)

    logger.info("Validating 12 documented foreign-key relationships...")
    relationships = validate_relationships(datasets)

    logger.info("Validating retail business rules...")
    business_rules = validate_business_rules(datasets)

    summary = {
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "source_dir": str(RAW_DATA_DIR.relative_to(PROJECT_ROOT)).replace("\\", "/"),
        "totals": {
            "datasets": len(dataset_profiles),
            "total_rows": sum(p["row_count"] for p in dataset_profiles),
            "total_size_kb": round(sum(p["file_size_kb"] for p in dataset_profiles), 2),
        },
        "dataset_profiles": dataset_profiles,
        "relationships": relationships,
        "business_rules": business_rules,
    }

    DOCS_DIR.mkdir(parents=True, exist_ok=True)
    JSON_REPORT_PATH.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    MARKDOWN_REPORT_PATH.write_text(build_markdown_report(summary), encoding="utf-8")

    # Console summary
    pk_failures = sum(1 for p in dataset_profiles if not p["primary_key"]["is_valid"])
    fk_failures = sum(1 for r in relationships if r["status"] == "FAIL")
    rule_fails = sum(1 for br in business_rules if br["status"] == "FAIL")
    rule_warns = sum(1 for br in business_rules if br["status"] == "WARNING")

    logger.info("=" * 72)
    logger.info("PROFILING COMPLETE")
    logger.info("Total datasets      : %d", summary["totals"]["datasets"])
    logger.info("Total rows          : %s", f"{summary['totals']['total_rows']:,}")
    logger.info("PK failures         : %d", pk_failures)
    logger.info("FK failures         : %d", fk_failures)
    logger.info("Business rule FAIL  : %d", rule_fails)
    logger.info("Business rule WARN  : %d", rule_warns)
    logger.info("Markdown report     : %s", MARKDOWN_REPORT_PATH)
    logger.info("JSON summary        : %s", JSON_REPORT_PATH)
    logger.info("Log file            : %s", LOG_FILE_PATH)
    logger.info("=" * 72)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
