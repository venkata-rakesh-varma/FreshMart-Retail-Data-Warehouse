# Known Limitations, Business Assumptions & Runtime Notes

## Business Logic Assumptions
1. **Cancelled Orders:** Orders with `order_status = 'Cancelled'` (410 orders, `14,642,061.55`) align 1:1 with `payment_status = 'Failed'`. They are stored in `fact_sales` with `is_cancelled = TRUE` for auditability and **excluded** from realized revenue, margin, units sold, and AOV metrics.
2. **Returns & Refunds Discrepancy (Real-World Insight):**
   - `orders` has **270** orders marked `Returned` (matching `270` `Refunded` payments totaling `10,113,090.23`).
   - `returns.csv` contains **592** item-level return events across **576** distinct orders totaling **`4,926,413.98`** (partial/item-level returns occur on orders still marked `Delivered`).
   - Therefore, Mart KPIs use **`fact_returns.refund_amount`** (`4,926,413.98`) aggregated at `order_item_id` grain before joining to `fact_sales` to avoid double counting.
3. **Synthetic-Data Quality Warnings (Flagged, Not Dropped):**
   - 76 customers had age `< 13` at `signup_date` (`dq_flag_underage_signup = TRUE`).
   - 33 `customer_updates` rows had `effective_timestamp < customer.signup_date` (`dq_flag_before_signup = TRUE`).
   - 1,331 orders had `order_timestamp < customer.signup_date` (`dq_flag_before_signup = TRUE`).
   - Dropping those orders would erase 13.3% of revenue, so they are preserved and transparently flagged.
4. **SCD Type 2 Baseline Effective Date:** Initial `dim_customer` rows use `effective_from = '2000-01-01 00:00:00'` so point-in-time lookups succeed cleanly even for the 1,331 orders preceding `signup_date`.
5. **Semi-Additive Inventory:** `quantity_on_hand` is summed across stores/products for a single snapshot date only — never across multiple monthly snapshots.
6. **Web Events:** `web_events.csv` is cleaned, staged, and DQ-validated (including 8,507 anonymous `customer_id` nulls and 9,840 null `product_id` values), ready for a future `fact_web_events` clickstream table.

## Runtime Verification Scope (Live PostgreSQL 18.4 + SQLite Mirror)
- **Live PostgreSQL 18.4 (`freshmart_dw`):** Full end-to-end execution verified (`exit code 0`, 1m 17s) across all 4 schemas (`staging`, `dq`, `dw`, `marts`), all 10 staging tables (`179,927` rows), 42 DQ checks (`0 FAIL`, `3 WARNING`), Star Schema DDL, Full + 2 Incremental ETL runs, SCD Type 2 (`3,100` rows), Idempotency (`0` duplicates), all PostgreSQL analytical views, and 19 Power BI CSV exports.
- **Offline SQLite mirror (`data/processed/freshmart_dw_local.db`):** Automated `pytest` suite (`16 / 16` passing) validates unit/cleaning rules, SCD Type 1 & 2, referential integrity, reconciliation, and mart aggregations without requiring DB credentials.
- **PostgreSQL + `psycopg` v3 strict typing fix:** Fixed `DatatypeMismatch` (`VARCHAR` → `DATE`/`TIMESTAMP`) by converting date/timestamp fields to real Python `datetime.date` / `datetime` objects prior to `to_sql()` and parameterized `text()` statements.
