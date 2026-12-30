# FreshMart QA & Automated Test Results (Phase 10)

## Execution Summary
- **Command:** `pytest tests -v --tb=short`
- **Environment:** Python 3.13.5, `pytest 9.2.0`, SQLAlchemy 2.1.10, Pandas 3.1.2
- **Result:** **16 / 16 PASSED in 3.49s** ✅

## Test Coverage Matrix

| Test File | Test Name | Purpose | Status |
|---|---|---|---|
| `test_cleaning.py` | `test_clean_customers_standardizes_and_rejects_bad_rows` | Standardization, duplicate PK, email/phone/sentinel rejection, underage flag | PASS |
| `test_cleaning.py` | `test_clean_orders_flags_before_signup_and_rejects_orphans` | Orphan FK rejection & soft warning flag preservation | PASS |
| `test_cleaning.py` | `test_clean_order_items_rejects_discount_exceeding_gross` | Business rule `discount <= gross` + derived net calculation | PASS |
| `test_cleaning.py` | `test_clean_products_rejects_non_positive_price` | Positive numeric enforcement | PASS |
| `test_cleaning.py` | `test_clean_web_events_preserves_nullable_fks` | Nullable FK preservation & orphan rejection | PASS |
| `test_etl_and_scd.py` | `test_source_to_stage_row_counts` | All 10 staging tables match source CSV counts (179,927 rows) | PASS |
| `test_etl_and_scd.py` | `test_warehouse_no_null_or_duplicate_primary_keys` | PK integrity across all 6 dimensions and 4 facts | PASS |
| `test_etl_and_scd.py` | `test_warehouse_referential_integrity` | Zero orphan FKs across all fact-to-dimension links | PASS |
| `test_etl_and_scd.py` | `test_scd2_history_and_one_current_row_per_customer` | 3,100 rows (2,500 current + 600 historical), exactly 1 current row/customer | PASS |
| `test_etl_and_scd.py` | `test_scd2_idempotency_rerun_inserts_zero` | Re-running SCD2 batch inserts 0 duplicate versions | PASS |
| `test_etl_and_scd.py` | `test_scd1_overwrites_in_place_without_adding_row` | In-place overwrite of `loyalty_tier` and `email` | PASS |
| `test_marts_and_reconciliation.py` | `test_staging_dw_financial_reconciliation` | `stg_order_items` == `fact_sales` == `fact_payments` (`370,379,765.13`) | PASS |
| `test_marts_and_reconciliation.py` | `test_dq_framework_zero_hard_failures` | 42 checks: 0 FAIL, 3 expected WARNING flags | PASS |
| `test_marts_and_reconciliation.py` | `test_marts_match_dw_valid_sales_and_no_double_counting` | Monthly/channel/store/category marts sum exactly to `355,737,703.58` | PASS |
| `test_marts_and_reconciliation.py` | `test_inventory_mart_grid_and_latest_snapshot` | 24 monthly snapshots = 96,000 rows; latest = 20 stores × 200 SKUs | PASS |
| `test_marts_and_reconciliation.py` | `test_business_rule_no_negative_quantities_or_prices` | Zero negative quantities, prices, discounts, stock, or refunds | PASS |
