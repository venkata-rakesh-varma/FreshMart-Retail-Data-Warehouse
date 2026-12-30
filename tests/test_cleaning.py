"""
Phase 10 — Unit & Data-Quality Tests for Phase 2 Cleaning Layer.
Covers standardization, deduplication, PK/FK checks, rejection routing,
and non-destructive quality flags.
"""

from __future__ import annotations

import pandas as pd

from src.transformations.clean_raw_data import (
    clean_customers,
    clean_order_items,
    clean_orders,
    clean_products,
    clean_web_events,
)

TS = "2026-12-30 22:00:00"


def test_clean_customers_standardizes_and_rejects_bad_rows() -> None:
    df = pd.DataFrame(
        [
            {
                "Customer ID": " c0001 ",
                "customer_name": "  Alice   Smith ",
                "email": "ALICE@EXAMPLE.COM ",
                "phone": "9876543210",
                "date_of_birth": "1990-01-01",
                "gender": "female",
                "city": "pune",
                "state": "maharashtra",
                "signup_date": "2024-01-01",
                "loyalty_tier": "gold",
            },
            # Duplicate PK
            {
                "Customer ID": "c0001",
                "customer_name": "Alice Dup",
                "email": "dup@example.com",
                "phone": "9876543211",
                "date_of_birth": "1991-01-01",
                "gender": "female",
                "city": "pune",
                "state": "maharashtra",
                "signup_date": "2024-01-01",
                "loyalty_tier": "silver",
            },
            # Invalid email, phone, sentinel city
            {
                "Customer ID": "C0002",
                "customer_name": "Bad Row",
                "email": "bad-email",
                "phone": "123",
                "date_of_birth": "2015-01-01",
                "gender": "male",
                "city": "N/A",
                "state": "Goa",
                "signup_date": "2024-01-01",
                "loyalty_tier": "bronze",
            },
            # Valid underage customer -> kept & flagged
            {
                "Customer ID": "C0003",
                "customer_name": "Young Buyer",
                "email": "young@example.com",
                "phone": "9999999999",
                "date_of_birth": "2016-01-01",
                "gender": "other",
                "city": "mumbai",
                "state": "maharashtra",
                "signup_date": "2024-01-01",
                "loyalty_tier": "bronze",
            },
        ]
    )
    valid_df, rej_df, flags = clean_customers(df, TS)

    assert len(valid_df) == 2
    assert len(rej_df) == 2
    assert valid_df.loc[0, "customer_id"] == "C0001"
    assert valid_df.loc[0, "customer_name"] == "Alice Smith"
    assert valid_df.loc[0, "email"] == "alice@example.com"
    assert flags["dq_flag_underage_signup"] == 1
    assert "duplicate_primary_key:customer_id" in rej_df.loc[0, "rejection_reason"]
    assert "invalid_format:email" in rej_df.loc[1, "rejection_reason"]
    assert "missing_required:city" in rej_df.loc[1, "rejection_reason"]


def test_clean_orders_flags_before_signup_and_rejects_orphans() -> None:
    cust = pd.DataFrame([{"customer_id": "C0001", "signup_date": "2024-01-01"}])
    stores = pd.DataFrame([{"store_id": "S001"}])
    orders = pd.DataFrame(
        [
            {"order_id": "O1", "customer_id": "C0001", "order_timestamp": "2023-05-01 10:00:00", "store_id": "S001", "channel": "Online", "order_status": "delivered"},
            {"order_id": "O2", "customer_id": "C9999", "order_timestamp": "2024-05-01 10:00:00", "store_id": "S999", "channel": "Online", "order_status": "delivered"},
        ]
    )
    valid_df, rej_df, flags = clean_orders(orders, cust, stores, TS)
    assert len(valid_df) == 1
    assert len(rej_df) == 1
    assert flags["dq_flag_before_signup"] == 1
    assert "orphan_fk:customer_id" in rej_df.loc[0, "rejection_reason"]
    assert "orphan_fk:store_id" in rej_df.loc[0, "rejection_reason"]


def test_clean_order_items_rejects_discount_exceeding_gross() -> None:
    orders = pd.DataFrame([{"order_id": "O1"}])
    prods = pd.DataFrame([{"product_id": "P001"}])
    oi = pd.DataFrame(
        [
            {"order_item_id": "OI1", "order_id": "O1", "product_id": "P001", "quantity": 2, "unit_price": 100.0, "discount_amount": 250.0},
            {"order_item_id": "OI2", "order_id": "O1", "product_id": "P001", "quantity": 2, "unit_price": 100.0, "discount_amount": 20.0},
        ]
    )
    valid_df, rej_df, _ = clean_order_items(oi, orders, prods, TS)
    assert len(valid_df) == 1
    assert float(valid_df.loc[0, "net_line_amount"]) == 180.0
    assert len(rej_df) == 1
    assert "discount_exceeds_gross_amount" in rej_df.loc[0, "rejection_reason"]


def test_clean_products_rejects_non_positive_price() -> None:
    prods = pd.DataFrame(
        [
            {"product_id": "P1", "product_name": "Good", "category": "Cat", "brand": "B", "unit_price": 100, "cost_price": 60, "reorder_level": 5, "is_active": "True"},
            {"product_id": "P2", "product_name": "Bad", "category": "Cat", "brand": "B", "unit_price": -10, "cost_price": 60, "reorder_level": 5, "is_active": "True"},
        ]
    )
    valid_df, rej_df, _ = clean_products(prods, TS)
    assert len(valid_df) == 1
    assert len(rej_df) == 1
    assert "unit_price_must_be_positive" in rej_df.loc[0, "rejection_reason"]


def test_clean_web_events_preserves_nullable_fks() -> None:
    cust = pd.DataFrame([{"customer_id": "C0001"}])
    prods = pd.DataFrame([{"product_id": "P001"}])
    events = pd.DataFrame(
        [
            {"event_id": "WE1", "session_id": "S1", "customer_id": None, "event_timestamp": "2025-01-01 00:00:00", "event_type": "page_view", "product_id": None, "device_type": "Mobile", "source": "Direct"},
            {"event_id": "WE2", "session_id": "S2", "customer_id": "C9999", "event_timestamp": "2025-01-01 00:00:00", "event_type": "product_view", "product_id": "P001", "device_type": "Desktop", "source": "Search"},
        ]
    )
    valid_df, rej_df, flags = clean_web_events(events, cust, prods, TS)
    assert len(valid_df) == 1
    assert len(rej_df) == 1
    assert flags["nullable_customer_id_anonymous"] == 1
    assert flags["nullable_product_id_none"] == 1
    assert "orphan_fk:customer_id" in rej_df.loc[0, "rejection_reason"]
