"""
FreshMart Enterprise Retail Data Warehouse
Phase 2: Data Cleaning & Standardization Pipeline

Reads the immutable raw CSV datasets from ``data/raw/``, applies consistent
standardization, type enforcement, deduplication, primary-key & foreign-key
validation, business-rule screening, and non-destructive data-quality flags.

Design decisions (confirmed after Phase 1 profiling):
- Preserve 100% of raw files in ``data/raw/`` (strictly read-only).
- Never silently discard invalid rows: any hard-rule failure is routed to
  ``data/rejected/<dataset>_rejected.csv`` with ``rejection_reason`` and
  ``rejected_at``.
- Keep and FLAG the 3 known synthetic-data warnings rather than rejecting them
  (preserving 100% of orders and revenue):
    1. ``customers.dq_flag_underage_signup`` (age < 13 at signup)
    2. ``customer_updates.dq_flag_before_signup`` (update before signup_date)
    3. ``orders.dq_flag_before_signup`` (order before signup_date)
- Force identifier columns (including ``customers.phone``) to strings so IDs
  are never treated as numeric metrics.
- Preserve intentionally nullable foreign keys in ``web_events``
  (``customer_id`` and ``product_id``).

Outputs:
- Cleaned datasets:  ``data/processed/<dataset>_clean.csv``
- Rejected datasets: ``data/rejected/<dataset>_rejected.csv`` (only when >0 rows,
  or summary tracked for all 10 datasets)
- Markdown report:   ``docs/cleaning_report.md``
- JSON summary:      ``docs/cleaning_summary.json``
- Log file:          ``logs/cleaning.log``
"""

from __future__ import annotations

import json
import re
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd

# Allow running directly via `python src/transformations/clean_raw_data.py`
PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.utils.io_utils import (  # noqa: E402
    DOCS_DIR,
    PROCESSED_DATA_DIR,
    RAW_DATA_DIR,
    REJECTED_DATA_DIR,
    clean_text_series,
    ensure_dir,
    get_logger,
    standardize_columns,
)

# ---------------------------------------------------------------------------
# Constants & Validation Patterns
# ---------------------------------------------------------------------------
EMAIL_REGEX = re.compile(r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$")
PHONE_REGEX = re.compile(r"^\d{10}$")

MARKDOWN_REPORT_PATH = DOCS_DIR / "cleaning_report.md"
JSON_REPORT_PATH = DOCS_DIR / "cleaning_summary.json"

# Processing order ensures parent dimension-like tables are cleaned before
# child tables so foreign-key checks run against validated parent keys.
PROCESSING_ORDER = [
    "customers",
    "customer_updates",
    "products",
    "stores",
    "orders",
    "order_items",
    "payments",
    "returns",
    "inventory_snapshots",
    "web_events",
]

# Columns explicitly loaded as strings from raw CSVs to prevent dtype coercion
STRING_DTYPES: dict[str, dict[str, str]] = {
    "customers": {"customer_id": "string", "phone": "string"},
    "customer_updates": {"update_id": "string", "customer_id": "string"},
    "products": {"product_id": "string"},
    "stores": {"store_id": "string"},
    "orders": {"order_id": "string", "customer_id": "string", "store_id": "string"},
    "order_items": {"order_item_id": "string", "order_id": "string", "product_id": "string"},
    "payments": {"payment_id": "string", "order_id": "string"},
    "returns": {"return_id": "string", "order_id": "string", "order_item_id": "string"},
    "inventory_snapshots": {"inventory_snapshot_id": "string", "store_id": "string", "product_id": "string"},
    "web_events": {"event_id": "string", "session_id": "string", "customer_id": "string", "product_id": "string"},
}


# ---------------------------------------------------------------------------
# Reason-Tracking Helper (Hard Rejection vs. Non-Destructive Warning Flag)
# ---------------------------------------------------------------------------
def append_reason(reasons: pd.Series, mask: pd.Series, reason: str) -> pd.Series:
    """Append ``reason`` (semicolon-delimited) to rows where ``mask`` is True."""
    mask = mask.fillna(False).astype(bool)
    if not mask.any():
        return reasons
    out = reasons.copy()
    existing = out.loc[mask]
    out.loc[mask] = existing.where(existing == "", existing + "; ") + reason
    return out


def split_valid_and_rejected(
    df: pd.DataFrame,
    reasons: pd.Series,
    rejected_at: str,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Split a DataFrame into valid rows and rejected rows with audit metadata."""
    reject_mask = reasons != ""
    valid_df = df.loc[~reject_mask].copy().reset_index(drop=True)
    rejected_df = df.loc[reject_mask].copy().reset_index(drop=True)
    if len(rejected_df) > 0:
        rejected_df["rejection_reason"] = reasons.loc[reject_mask].values
        rejected_df["rejected_at"] = rejected_at
    return valid_df, rejected_df


def deduplicate_exact_and_pk(
    df: pd.DataFrame,
    pk_col: str,
    reasons: pd.Series,
) -> pd.Series:
    """Flag exact duplicate rows and duplicate primary keys (keeping first occurrence)."""
    exact_dup_mask = df.duplicated(keep="first")
    reasons = append_reason(reasons, exact_dup_mask, "exact_duplicate_row")

    if pk_col in df.columns:
        pk_null_mask = df[pk_col].isna()
        reasons = append_reason(reasons, pk_null_mask, f"null_primary_key:{pk_col}")

        pk_non_null = df[pk_col].notna()
        pk_dup_mask = pk_non_null & df.duplicated(subset=[pk_col], keep="first") & ~exact_dup_mask
        reasons = append_reason(reasons, pk_dup_mask, f"duplicate_primary_key:{pk_col}")

    return reasons


def parse_bool_series(series: pd.Series) -> pd.Series:
    """Convert common boolean representations into nullable pandas boolean dtype."""
    mapping = {
        "true": True,
        "1": True,
        "yes": True,
        "y": True,
        "false": False,
        "0": False,
        "no": False,
        "n": False,
    }
    normalized = series.astype("string").str.strip().str.lower()
    return normalized.map(mapping).astype("boolean")


def format_date_iso(series: pd.Series) -> pd.Series:
    """Format parsed datetime Series as ISO date string ``YYYY-MM-DD``."""
    return series.dt.strftime("%Y-%m-%d")


def format_timestamp_iso(series: pd.Series) -> pd.Series:
    """Format parsed datetime Series as ISO timestamp ``YYYY-MM-DD HH:MM:SS``."""
    return series.dt.strftime("%Y-%m-%d %H:%M:%S")


# ---------------------------------------------------------------------------
# Per-Dataset Cleaning & Validation Functions
# ---------------------------------------------------------------------------
def clean_customers(raw_df: pd.DataFrame, run_ts: str) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, int]]:
    df = standardize_columns(raw_df)
    reasons = pd.Series("", index=df.index, dtype="object")

    # Text standardization
    df["customer_id"] = clean_text_series(df["customer_id"], case="upper")
    df["customer_name"] = clean_text_series(df["customer_name"])
    df["email"] = clean_text_series(df["email"], case="lower")
    df["phone"] = clean_text_series(df["phone"]).str.replace(r"\D+", "", regex=True)
    df["gender"] = clean_text_series(df["gender"], case="title")
    df["city"] = clean_text_series(df["city"], case="title")
    df["state"] = clean_text_series(df["state"], case="title")
    df["loyalty_tier"] = clean_text_series(df["loyalty_tier"], case="title")

    # Date conversions
    dob_dt = pd.to_datetime(df["date_of_birth"], errors="coerce")
    signup_dt = pd.to_datetime(df["signup_date"], errors="coerce")

    # Deduplication & PK check
    reasons = deduplicate_exact_and_pk(df, "customer_id", reasons)

    # Mandatory fields & format rules (hard rejections)
    for col in ["customer_name", "email", "phone", "date_of_birth", "city", "state", "signup_date"]:
        reasons = append_reason(reasons, df[col].isna(), f"missing_required:{col}")

    reasons = append_reason(reasons, dob_dt.isna() & df["date_of_birth"].notna(), "invalid_date:date_of_birth")
    reasons = append_reason(reasons, signup_dt.isna() & df["signup_date"].notna(), "invalid_date:signup_date")
    reasons = append_reason(
        reasons,
        df["email"].notna() & ~df["email"].fillna("").str.match(EMAIL_REGEX),
        "invalid_format:email",
    )
    reasons = append_reason(
        reasons,
        df["phone"].notna() & ~df["phone"].fillna("").str.match(PHONE_REGEX),
        "invalid_format:phone",
    )
    reasons = append_reason(reasons, dob_dt.notna() & signup_dt.notna() & (dob_dt >= signup_dt), "dob_after_signup")

    # Natural unique key check on email (keep first)
    email_dup = df["email"].notna() & df.duplicated(subset=["email"], keep="first")
    reasons = append_reason(reasons, email_dup, "duplicate_natural_key:email")

    # Non-destructive warning flag (Option 1 confirmed)
    age_at_signup = (signup_dt - dob_dt).dt.days / 365.25
    df["dq_flag_underage_signup"] = (age_at_signup < 13).fillna(False).astype(bool)
    df["dq_warning_notes"] = ""
    df.loc[df["dq_flag_underage_signup"], "dq_warning_notes"] = "customer_age_under_13_at_signup"

    # Canonical ISO date output
    df["date_of_birth"] = format_date_iso(dob_dt)
    df["signup_date"] = format_date_iso(signup_dt)

    valid_df, rejected_df = split_valid_and_rejected(df, reasons, run_ts)
    warning_counts = {"dq_flag_underage_signup": int(valid_df["dq_flag_underage_signup"].sum())}
    return valid_df, rejected_df, warning_counts


def clean_customer_updates(
    raw_df: pd.DataFrame,
    valid_customers: pd.DataFrame,
    run_ts: str,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, int]]:
    df = standardize_columns(raw_df)
    reasons = pd.Series("", index=df.index, dtype="object")

    df["update_id"] = clean_text_series(df["update_id"], case="upper")
    df["customer_id"] = clean_text_series(df["customer_id"], case="upper")
    df["attribute_name"] = clean_text_series(df["attribute_name"], case="lower")
    df["old_value"] = clean_text_series(df["old_value"])
    df["new_value"] = clean_text_series(df["new_value"])
    df["change_source"] = clean_text_series(df["change_source"])

    eff_dt = pd.to_datetime(df["effective_timestamp"], errors="coerce")

    reasons = deduplicate_exact_and_pk(df, "update_id", reasons)

    for col in ["customer_id", "effective_timestamp", "attribute_name", "old_value", "new_value", "change_source"]:
        reasons = append_reason(reasons, df[col].isna(), f"missing_required:{col}")

    reasons = append_reason(reasons, eff_dt.isna() & df["effective_timestamp"].notna(), "invalid_timestamp:effective_timestamp")
    reasons = append_reason(
        reasons,
        df["old_value"].notna() & df["new_value"].notna() & (df["old_value"] == df["new_value"]),
        "no_op_update:old_equals_new",
    )

    # Foreign-key check: customer_id -> customers.customer_id
    valid_cust_ids = set(valid_customers["customer_id"].dropna())
    reasons = append_reason(
        reasons,
        df["customer_id"].notna() & ~df["customer_id"].isin(valid_cust_ids),
        "orphan_fk:customer_id",
    )

    # Non-destructive warning flag (Option 1 confirmed): effective_timestamp < signup_date
    cust_signup_map = pd.to_datetime(valid_customers.set_index("customer_id")["signup_date"], errors="coerce")
    matched_signup = df["customer_id"].map(cust_signup_map)
    before_signup = eff_dt.notna() & matched_signup.notna() & (eff_dt < matched_signup)
    df["dq_flag_before_signup"] = before_signup.fillna(False).astype(bool)
    df["dq_warning_notes"] = ""
    df.loc[df["dq_flag_before_signup"], "dq_warning_notes"] = "effective_timestamp_before_customer_signup_date"

    df["effective_timestamp"] = format_timestamp_iso(eff_dt)

    valid_df, rejected_df = split_valid_and_rejected(df, reasons, run_ts)
    warning_counts = {"dq_flag_before_signup": int(valid_df["dq_flag_before_signup"].sum())}
    return valid_df, rejected_df, warning_counts


def clean_products(raw_df: pd.DataFrame, run_ts: str) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, int]]:
    df = standardize_columns(raw_df)
    reasons = pd.Series("", index=df.index, dtype="object")

    df["product_id"] = clean_text_series(df["product_id"], case="upper")
    df["product_name"] = clean_text_series(df["product_name"])
    df["category"] = clean_text_series(df["category"])
    df["brand"] = clean_text_series(df["brand"])

    unit_price = pd.to_numeric(df["unit_price"], errors="coerce").round(2)
    cost_price = pd.to_numeric(df["cost_price"], errors="coerce").round(2)
    reorder_level = pd.to_numeric(df["reorder_level"], errors="coerce")
    is_active = parse_bool_series(df["is_active"])

    reasons = deduplicate_exact_and_pk(df, "product_id", reasons)

    for col in ["product_name", "category", "brand"]:
        reasons = append_reason(reasons, df[col].isna(), f"missing_required:{col}")

    reasons = append_reason(reasons, unit_price.isna() | (unit_price <= 0), "invalid_numeric:unit_price_must_be_positive")
    reasons = append_reason(reasons, cost_price.isna() | (cost_price <= 0), "invalid_numeric:cost_price_must_be_positive")
    reasons = append_reason(reasons, reorder_level.isna() | (reorder_level < 0), "invalid_numeric:reorder_level_negative")
    reasons = append_reason(reasons, is_active.isna(), "invalid_boolean:is_active")

    # Warning flag if cost exceeds unit price (negative gross margin)
    neg_margin = unit_price.notna() & cost_price.notna() & (unit_price < cost_price)
    df["dq_flag_negative_margin"] = neg_margin.fillna(False).astype(bool)
    df["dq_warning_notes"] = ""
    df.loc[df["dq_flag_negative_margin"], "dq_warning_notes"] = "unit_price_below_cost_price"

    df["unit_price"] = unit_price
    df["cost_price"] = cost_price
    df["reorder_level"] = reorder_level.astype("Int64")
    df["is_active"] = is_active

    valid_df, rejected_df = split_valid_and_rejected(df, reasons, run_ts)
    warning_counts = {"dq_flag_negative_margin": int(valid_df["dq_flag_negative_margin"].sum())}
    return valid_df, rejected_df, warning_counts


def clean_stores(raw_df: pd.DataFrame, run_ts: str) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, int]]:
    df = standardize_columns(raw_df)
    reasons = pd.Series("", index=df.index, dtype="object")

    df["store_id"] = clean_text_series(df["store_id"], case="upper")
    df["store_name"] = clean_text_series(df["store_name"])
    df["city"] = clean_text_series(df["city"], case="title")
    df["state"] = clean_text_series(df["state"], case="title")
    df["store_type"] = clean_text_series(df["store_type"], case="title")

    opened_dt = pd.to_datetime(df["opened_date"], errors="coerce")

    reasons = deduplicate_exact_and_pk(df, "store_id", reasons)

    for col in ["store_name", "city", "state", "store_type", "opened_date"]:
        reasons = append_reason(reasons, df[col].isna(), f"missing_required:{col}")

    reasons = append_reason(reasons, opened_dt.isna() & df["opened_date"].notna(), "invalid_date:opened_date")

    df["opened_date"] = format_date_iso(opened_dt)

    valid_df, rejected_df = split_valid_and_rejected(df, reasons, run_ts)
    return valid_df, rejected_df, {}


def clean_orders(
    raw_df: pd.DataFrame,
    valid_customers: pd.DataFrame,
    valid_stores: pd.DataFrame,
    run_ts: str,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, int]]:
    df = standardize_columns(raw_df)
    reasons = pd.Series("", index=df.index, dtype="object")

    df["order_id"] = clean_text_series(df["order_id"], case="upper")
    df["customer_id"] = clean_text_series(df["customer_id"], case="upper")
    df["store_id"] = clean_text_series(df["store_id"], case="upper")
    df["channel"] = clean_text_series(df["channel"])
    df["order_status"] = clean_text_series(df["order_status"], case="title")

    order_dt = pd.to_datetime(df["order_timestamp"], errors="coerce")

    reasons = deduplicate_exact_and_pk(df, "order_id", reasons)

    for col in ["customer_id", "store_id", "order_timestamp", "channel", "order_status"]:
        reasons = append_reason(reasons, df[col].isna(), f"missing_required:{col}")

    reasons = append_reason(reasons, order_dt.isna() & df["order_timestamp"].notna(), "invalid_timestamp:order_timestamp")

    # Foreign-key checks
    valid_cust_ids = set(valid_customers["customer_id"].dropna())
    valid_store_ids = set(valid_stores["store_id"].dropna())
    reasons = append_reason(
        reasons,
        df["customer_id"].notna() & ~df["customer_id"].isin(valid_cust_ids),
        "orphan_fk:customer_id",
    )
    reasons = append_reason(
        reasons,
        df["store_id"].notna() & ~df["store_id"].isin(valid_store_ids),
        "orphan_fk:store_id",
    )

    # Non-destructive warning flag (Option 1 confirmed): order_timestamp < customer.signup_date
    cust_signup_map = pd.to_datetime(valid_customers.set_index("customer_id")["signup_date"], errors="coerce")
    matched_signup = df["customer_id"].map(cust_signup_map)
    before_signup = order_dt.notna() & matched_signup.notna() & (order_dt.dt.normalize() < matched_signup.dt.normalize())
    df["dq_flag_before_signup"] = before_signup.fillna(False).astype(bool)
    df["dq_warning_notes"] = ""
    df.loc[df["dq_flag_before_signup"], "dq_warning_notes"] = "order_timestamp_before_customer_signup_date"

    df["order_timestamp"] = format_timestamp_iso(order_dt)

    valid_df, rejected_df = split_valid_and_rejected(df, reasons, run_ts)
    warning_counts = {"dq_flag_before_signup": int(valid_df["dq_flag_before_signup"].sum())}
    return valid_df, rejected_df, warning_counts


def clean_order_items(
    raw_df: pd.DataFrame,
    valid_orders: pd.DataFrame,
    valid_products: pd.DataFrame,
    run_ts: str,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, int]]:
    df = standardize_columns(raw_df)
    reasons = pd.Series("", index=df.index, dtype="object")

    df["order_item_id"] = clean_text_series(df["order_item_id"], case="upper")
    df["order_id"] = clean_text_series(df["order_id"], case="upper")
    df["product_id"] = clean_text_series(df["product_id"], case="upper")

    quantity = pd.to_numeric(df["quantity"], errors="coerce")
    unit_price = pd.to_numeric(df["unit_price"], errors="coerce").round(2)
    discount_amount = pd.to_numeric(df["discount_amount"], errors="coerce").round(2)

    reasons = deduplicate_exact_and_pk(df, "order_item_id", reasons)

    for col in ["order_id", "product_id"]:
        reasons = append_reason(reasons, df[col].isna(), f"missing_required:{col}")

    reasons = append_reason(reasons, quantity.isna() | (quantity <= 0), "invalid_numeric:quantity_must_be_positive")
    reasons = append_reason(reasons, unit_price.isna() | (unit_price <= 0), "invalid_numeric:unit_price_must_be_positive")
    reasons = append_reason(reasons, discount_amount.isna() | (discount_amount < 0), "invalid_numeric:discount_negative")

    gross_amount = quantity * unit_price
    reasons = append_reason(
        reasons,
        gross_amount.notna() & discount_amount.notna() & (discount_amount > gross_amount + 0.01),
        "discount_exceeds_gross_amount",
    )

    # Foreign-key checks
    valid_order_ids = set(valid_orders["order_id"].dropna())
    valid_product_ids = set(valid_products["product_id"].dropna())
    reasons = append_reason(
        reasons,
        df["order_id"].notna() & ~df["order_id"].isin(valid_order_ids),
        "orphan_fk:order_id",
    )
    reasons = append_reason(
        reasons,
        df["product_id"].notna() & ~df["product_id"].isin(valid_product_ids),
        "orphan_fk:product_id",
    )

    df["quantity"] = quantity.astype("Int64")
    df["unit_price"] = unit_price
    df["discount_amount"] = discount_amount
    # Derived standardized helper metrics (useful for reconciliation & staging checks)
    df["gross_line_amount"] = gross_amount.round(2)
    df["net_line_amount"] = (gross_amount - discount_amount).round(2)

    valid_df, rejected_df = split_valid_and_rejected(df, reasons, run_ts)
    return valid_df, rejected_df, {}


def clean_payments(
    raw_df: pd.DataFrame,
    valid_orders: pd.DataFrame,
    run_ts: str,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, int]]:
    df = standardize_columns(raw_df)
    reasons = pd.Series("", index=df.index, dtype="object")

    df["payment_id"] = clean_text_series(df["payment_id"], case="upper")
    df["order_id"] = clean_text_series(df["order_id"], case="upper")
    df["payment_method"] = clean_text_series(df["payment_method"])
    df["payment_status"] = clean_text_series(df["payment_status"], case="title")

    pay_dt = pd.to_datetime(df["payment_timestamp"], errors="coerce")
    pay_amt = pd.to_numeric(df["payment_amount"], errors="coerce").round(2)

    reasons = deduplicate_exact_and_pk(df, "payment_id", reasons)

    for col in ["order_id", "payment_timestamp", "payment_method", "payment_status"]:
        reasons = append_reason(reasons, df[col].isna(), f"missing_required:{col}")

    reasons = append_reason(reasons, pay_dt.isna() & df["payment_timestamp"].notna(), "invalid_timestamp:payment_timestamp")
    reasons = append_reason(reasons, pay_amt.isna() | (pay_amt < 0), "invalid_numeric:payment_amount_negative")

    # Foreign-key check
    valid_order_ids = set(valid_orders["order_id"].dropna())
    reasons = append_reason(
        reasons,
        df["order_id"].notna() & ~df["order_id"].isin(valid_order_ids),
        "orphan_fk:order_id",
    )

    df["payment_timestamp"] = format_timestamp_iso(pay_dt)
    df["payment_amount"] = pay_amt

    valid_df, rejected_df = split_valid_and_rejected(df, reasons, run_ts)
    return valid_df, rejected_df, {}


def clean_returns(
    raw_df: pd.DataFrame,
    valid_orders: pd.DataFrame,
    valid_order_items: pd.DataFrame,
    run_ts: str,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, int]]:
    df = standardize_columns(raw_df)
    reasons = pd.Series("", index=df.index, dtype="object")

    df["return_id"] = clean_text_series(df["return_id"], case="upper")
    df["order_id"] = clean_text_series(df["order_id"], case="upper")
    df["order_item_id"] = clean_text_series(df["order_item_id"], case="upper")
    df["return_reason"] = clean_text_series(df["return_reason"])
    df["return_status"] = clean_text_series(df["return_status"], case="title")

    return_dt = pd.to_datetime(df["return_date"], errors="coerce")
    return_qty = pd.to_numeric(df["return_quantity"], errors="coerce")
    refund_amt = pd.to_numeric(df["refund_amount"], errors="coerce").round(2)

    reasons = deduplicate_exact_and_pk(df, "return_id", reasons)

    for col in ["order_id", "order_item_id", "return_date", "return_reason", "return_status"]:
        reasons = append_reason(reasons, df[col].isna(), f"missing_required:{col}")

    reasons = append_reason(reasons, return_dt.isna() & df["return_date"].notna(), "invalid_date:return_date")
    reasons = append_reason(reasons, return_qty.isna() | (return_qty <= 0), "invalid_numeric:return_quantity_must_be_positive")
    reasons = append_reason(reasons, refund_amt.isna() | (refund_amt < 0), "invalid_numeric:refund_amount_negative")

    # Foreign-key & cross-field consistency checks
    valid_order_ids = set(valid_orders["order_id"].dropna())
    oi_lookup = valid_order_items.set_index("order_item_id")[["order_id", "quantity", "net_line_amount"]]

    reasons = append_reason(
        reasons,
        df["order_id"].notna() & ~df["order_id"].isin(valid_order_ids),
        "orphan_fk:order_id",
    )
    reasons = append_reason(
        reasons,
        df["order_item_id"].notna() & ~df["order_item_id"].isin(oi_lookup.index),
        "orphan_fk:order_item_id",
    )

    matched_order_id = df["order_item_id"].map(oi_lookup["order_id"])
    matched_qty = df["order_item_id"].map(oi_lookup["quantity"])
    matched_net = df["order_item_id"].map(oi_lookup["net_line_amount"])

    reasons = append_reason(
        reasons,
        matched_order_id.notna() & (df["order_id"] != matched_order_id),
        "order_id_mismatch_with_order_item",
    )
    reasons = append_reason(
        reasons,
        matched_qty.notna() & return_qty.notna() & (return_qty > matched_qty),
        "return_quantity_exceeds_ordered_quantity",
    )
    reasons = append_reason(
        reasons,
        matched_net.notna() & refund_amt.notna() & (refund_amt > matched_net + 0.05),
        "refund_exceeds_net_line_amount",
    )

    df["return_date"] = format_date_iso(return_dt)
    df["return_quantity"] = return_qty.astype("Int64")
    df["refund_amount"] = refund_amt

    valid_df, rejected_df = split_valid_and_rejected(df, reasons, run_ts)
    return valid_df, rejected_df, {}


def clean_inventory_snapshots(
    raw_df: pd.DataFrame,
    valid_stores: pd.DataFrame,
    valid_products: pd.DataFrame,
    run_ts: str,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, int]]:
    df = standardize_columns(raw_df)
    reasons = pd.Series("", index=df.index, dtype="object")

    df["inventory_snapshot_id"] = clean_text_series(df["inventory_snapshot_id"], case="upper")
    df["store_id"] = clean_text_series(df["store_id"], case="upper")
    df["product_id"] = clean_text_series(df["product_id"], case="upper")

    snap_dt = pd.to_datetime(df["snapshot_date"], errors="coerce")
    qoh = pd.to_numeric(df["quantity_on_hand"], errors="coerce")
    reorder = pd.to_numeric(df["reorder_level"], errors="coerce")

    reasons = deduplicate_exact_and_pk(df, "inventory_snapshot_id", reasons)

    for col in ["snapshot_date", "store_id", "product_id"]:
        reasons = append_reason(reasons, df[col].isna(), f"missing_required:{col}")

    reasons = append_reason(reasons, snap_dt.isna() & df["snapshot_date"].notna(), "invalid_date:snapshot_date")
    reasons = append_reason(reasons, qoh.isna() | (qoh < 0), "invalid_numeric:quantity_on_hand_negative")
    reasons = append_reason(reasons, reorder.isna() | (reorder < 0), "invalid_numeric:reorder_level_negative")

    # Natural composite key duplicate check
    nat_dup = df.duplicated(subset=["snapshot_date", "store_id", "product_id"], keep="first")
    reasons = append_reason(reasons, nat_dup, "duplicate_natural_key:snapshot_date_store_product")

    # Foreign-key checks
    valid_store_ids = set(valid_stores["store_id"].dropna())
    valid_product_ids = set(valid_products["product_id"].dropna())
    reasons = append_reason(
        reasons,
        df["store_id"].notna() & ~df["store_id"].isin(valid_store_ids),
        "orphan_fk:store_id",
    )
    reasons = append_reason(
        reasons,
        df["product_id"].notna() & ~df["product_id"].isin(valid_product_ids),
        "orphan_fk:product_id",
    )

    df["snapshot_date"] = format_date_iso(snap_dt)
    df["quantity_on_hand"] = qoh.astype("Int64")
    df["reorder_level"] = reorder.astype("Int64")

    valid_df, rejected_df = split_valid_and_rejected(df, reasons, run_ts)
    return valid_df, rejected_df, {}


def clean_web_events(
    raw_df: pd.DataFrame,
    valid_customers: pd.DataFrame,
    valid_products: pd.DataFrame,
    run_ts: str,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, int]]:
    df = standardize_columns(raw_df)
    reasons = pd.Series("", index=df.index, dtype="object")

    df["event_id"] = clean_text_series(df["event_id"], case="upper")
    df["session_id"] = clean_text_series(df["session_id"], case="upper")
    # Preserve intentionally nullable FKs (empty/sentinel -> pd.NA)
    df["customer_id"] = clean_text_series(df["customer_id"], case="upper")
    df["product_id"] = clean_text_series(df["product_id"], case="upper")
    df["event_type"] = clean_text_series(df["event_type"], case="lower")
    df["device_type"] = clean_text_series(df["device_type"], case="title")
    df["source"] = clean_text_series(df["source"], case="title")

    event_dt = pd.to_datetime(df["event_timestamp"], errors="coerce")

    reasons = deduplicate_exact_and_pk(df, "event_id", reasons)

    for col in ["session_id", "event_timestamp", "event_type", "device_type", "source"]:
        reasons = append_reason(reasons, df[col].isna(), f"missing_required:{col}")

    reasons = append_reason(reasons, event_dt.isna() & df["event_timestamp"].notna(), "invalid_timestamp:event_timestamp")

    # Foreign-key checks ONLY for non-null optional FKs
    valid_cust_ids = set(valid_customers["customer_id"].dropna())
    valid_product_ids = set(valid_products["product_id"].dropna())
    reasons = append_reason(
        reasons,
        df["customer_id"].notna() & ~df["customer_id"].isin(valid_cust_ids),
        "orphan_fk:customer_id",
    )
    reasons = append_reason(
        reasons,
        df["product_id"].notna() & ~df["product_id"].isin(valid_product_ids),
        "orphan_fk:product_id",
    )

    df["event_timestamp"] = format_timestamp_iso(event_dt)

    valid_df, rejected_df = split_valid_and_rejected(df, reasons, run_ts)
    warning_counts = {
        "nullable_customer_id_anonymous": int(valid_df["customer_id"].isna().sum()),
        "nullable_product_id_none": int(valid_df["product_id"].isna().sum()),
    }
    return valid_df, rejected_df, warning_counts


# ---------------------------------------------------------------------------
# Report Builder
# ---------------------------------------------------------------------------
def build_markdown_report(summary: dict[str, Any]) -> str:
    lines: list[str] = [
        "# FreshMart Retail Data Warehouse — Phase 2 Cleaning & Standardization Report",
        "",
        f"- **Executed at:** {summary['executed_at']}",
        f"- **Source directory:** `{summary['source_dir']}` (immutable, untouched)",
        f"- **Processed directory:** `{summary['processed_dir']}`",
        f"- **Rejected directory:** `{summary['rejected_dir']}`",
        f"- **Total raw rows:** {summary['totals']['raw_rows']:,}",
        f"- **Total clean rows:** {summary['totals']['clean_rows']:,}",
        f"- **Total rejected rows:** {summary['totals']['rejected_rows']:,}",
        "",
        "## 1. Row-Count Reconciliation",
        "",
        "| Dataset | Raw Rows | Clean Rows | Rejected Rows | Balanced (`raw = clean + rejected`) | Quality Flags / Notes |",
        "|---|---:|---:|---:|---|---|",
    ]
    for ds in summary["datasets"]:
        balanced = "PASS" if ds["raw_rows"] == ds["clean_rows"] + ds["rejected_rows"] else "FAIL"
        notes = (
            ", ".join(f"`{k}`: {v:,}" for k, v in ds["flags"].items())
            if ds["flags"]
            else "—"
        )
        lines.append(
            f"| `{ds['dataset']}` | {ds['raw_rows']:,} | {ds['clean_rows']:,} | {ds['rejected_rows']:,} | "
            f"**{balanced}** | {notes} |"
        )
    lines.extend(
        [
            "",
            "## 2. Standardization Rules Applied",
            "",
            "- **Column names:** Converted to trimmed lowercase `snake_case`.",
            "- **Identifiers:** Loaded as `string` (including `customers.phone`) to prevent numeric coercion.",
            "- **Text casing:** Emails lowercased; IDs uppercased; cities/states/tiers/genders/statuses Title-Cased; whitespace trimmed and collapsed.",
            "- **Sentinels:** Blank strings and placeholder tokens (`null`, `none`, `n/a`, `na`, `nan`, `-`) normalized to true `NULL`.",
            "- **Dates & timestamps:** Parsed and formatted as ISO-8601 (`YYYY-MM-DD` / `YYYY-MM-DD HH:MM:SS`).",
            "- **Derived fields added in `order_items_clean.csv`:** `gross_line_amount`, `net_line_amount` (rounded to 2 decimals).",
            "- **Non-destructive DQ flags:**",
            "  - `customers_clean.csv`: `dq_flag_underage_signup`, `dq_warning_notes`",
            "  - `customer_updates_clean.csv`: `dq_flag_before_signup`, `dq_warning_notes`",
            "  - `orders_clean.csv`: `dq_flag_before_signup`, `dq_warning_notes`",
            "  - `products_clean.csv`: `dq_flag_negative_margin`, `dq_warning_notes`",
            "",
            "## 3. Financial Baseline Check (Cleaned Layer)",
            "",
            f"- **Order items net sum:** {summary['reconciliation']['order_items_net_total']:,.2f}",
            f"- **Payments total (all statuses):** {summary['reconciliation']['payments_total']:,.2f}",
            f"- **Difference:** {summary['reconciliation']['payment_vs_items_diff']:,.2f}",
            "",
        ]
    )
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Main Orchestrator
# ---------------------------------------------------------------------------
def main() -> int:
    logger = get_logger("freshmart.cleaning", "cleaning.log")
    run_ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    logger.info("Starting FreshMart Phase 2 Data Cleaning & Standardization")

    ensure_dir(PROCESSED_DATA_DIR)
    ensure_dir(REJECTED_DATA_DIR)
    ensure_dir(DOCS_DIR)

    cleaned: dict[str, pd.DataFrame] = {}
    dataset_summaries: list[dict[str, Any]] = []

    for name in PROCESSING_ORDER:
        raw_path = RAW_DATA_DIR / f"{name}.csv"
        if not raw_path.exists():
            raise FileNotFoundError(f"Missing raw CSV file: {raw_path}")

        raw_df = pd.read_csv(raw_path, dtype=STRING_DTYPES.get(name, {}), encoding="utf-8")

        if name == "customers":
            valid_df, rej_df, flags = clean_customers(raw_df, run_ts)
        elif name == "customer_updates":
            valid_df, rej_df, flags = clean_customer_updates(raw_df, cleaned["customers"], run_ts)
        elif name == "products":
            valid_df, rej_df, flags = clean_products(raw_df, run_ts)
        elif name == "stores":
            valid_df, rej_df, flags = clean_stores(raw_df, run_ts)
        elif name == "orders":
            valid_df, rej_df, flags = clean_orders(raw_df, cleaned["customers"], cleaned["stores"], run_ts)
        elif name == "order_items":
            valid_df, rej_df, flags = clean_order_items(raw_df, cleaned["orders"], cleaned["products"], run_ts)
        elif name == "payments":
            valid_df, rej_df, flags = clean_payments(raw_df, cleaned["orders"], run_ts)
        elif name == "returns":
            valid_df, rej_df, flags = clean_returns(raw_df, cleaned["orders"], cleaned["order_items"], run_ts)
        elif name == "inventory_snapshots":
            valid_df, rej_df, flags = clean_inventory_snapshots(raw_df, cleaned["stores"], cleaned["products"], run_ts)
        elif name == "web_events":
            valid_df, rej_df, flags = clean_web_events(raw_df, cleaned["customers"], cleaned["products"], run_ts)
        else:
            raise ValueError(f"Unsupported dataset: {name}")

        cleaned[name] = valid_df

        clean_path = PROCESSED_DATA_DIR / f"{name}_clean.csv"
        valid_df.to_csv(clean_path, index=False, encoding="utf-8")

        rej_path = REJECTED_DATA_DIR / f"{name}_rejected.csv"
        if len(rej_df) > 0:
            rej_df.to_csv(rej_path, index=False, encoding="utf-8")
        elif rej_path.exists():
            # Remove stale rejection file from an earlier run so folder stays accurate
            rej_path.unlink()

        dataset_summaries.append(
            {
                "dataset": name,
                "raw_rows": int(len(raw_df)),
                "clean_rows": int(len(valid_df)),
                "rejected_rows": int(len(rej_df)),
                "flags": flags,
                "clean_file": str(clean_path.relative_to(PROJECT_ROOT)).replace("\\", "/"),
                "rejected_file": str(rej_path.relative_to(PROJECT_ROOT)).replace("\\", "/") if len(rej_df) > 0 else None,
            }
        )
        logger.info(
            "Cleaned %-20s | raw=%6d | clean=%6d | rejected=%4d | flags=%s",
            name,
            len(raw_df),
            len(valid_df),
            len(rej_df),
            flags,
        )

    # Financial reconciliation check on cleaned layer
    items_net_total = round(float(cleaned["order_items"]["net_line_amount"].sum()), 2)
    payments_total = round(float(cleaned["payments"]["payment_amount"].sum()), 2)
    diff = round(payments_total - items_net_total, 2)

    summary = {
        "executed_at": run_ts,
        "source_dir": "data/raw",
        "processed_dir": "data/processed",
        "rejected_dir": "data/rejected",
        "totals": {
            "datasets": len(dataset_summaries),
            "raw_rows": sum(d["raw_rows"] for d in dataset_summaries),
            "clean_rows": sum(d["clean_rows"] for d in dataset_summaries),
            "rejected_rows": sum(d["rejected_rows"] for d in dataset_summaries),
        },
        "reconciliation": {
            "order_items_net_total": items_net_total,
            "payments_total": payments_total,
            "payment_vs_items_diff": diff,
        },
        "datasets": dataset_summaries,
    }

    JSON_REPORT_PATH.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    MARKDOWN_REPORT_PATH.write_text(build_markdown_report(summary), encoding="utf-8")

    logger.info("=" * 72)
    logger.info("CLEANING COMPLETE")
    logger.info("Total raw rows        : %s", f"{summary['totals']['raw_rows']:,}")
    logger.info("Total clean rows      : %s", f"{summary['totals']['clean_rows']:,}")
    logger.info("Total rejected rows   : %s", f"{summary['totals']['rejected_rows']:,}")
    logger.info("Order items net total : %.2f", items_net_total)
    logger.info("Payments total        : %.2f", payments_total)
    logger.info("Financial diff        : %.2f", diff)
    logger.info("Cleaning report       : %s", MARKDOWN_REPORT_PATH)
    logger.info("=" * 72)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
