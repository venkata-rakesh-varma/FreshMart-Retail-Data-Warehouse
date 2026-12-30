# FreshMart Retail Data Warehouse — Phase 2 Cleaning & Standardization Report

- **Executed at:** 2026-12-30 22:19:26
- **Source directory:** `data/raw` (immutable, untouched)
- **Processed directory:** `data/processed`
- **Rejected directory:** `data/rejected`
- **Total raw rows:** 179,927
- **Total clean rows:** 179,927
- **Total rejected rows:** 0

## 1. Row-Count Reconciliation

| Dataset | Raw Rows | Clean Rows | Rejected Rows | Balanced (`raw = clean + rejected`) | Quality Flags / Notes |
|---|---:|---:|---:|---|---|
| `customers` | 2,500 | 2,500 | 0 | **PASS** | `dq_flag_underage_signup`: 76 |
| `customer_updates` | 600 | 600 | 0 | **PASS** | `dq_flag_before_signup`: 33 |
| `products` | 200 | 200 | 0 | **PASS** | `dq_flag_negative_margin`: 0 |
| `stores` | 20 | 20 | 0 | **PASS** | — |
| `orders` | 10,000 | 10,000 | 0 | **PASS** | `dq_flag_before_signup`: 1,331 |
| `order_items` | 30,015 | 30,015 | 0 | **PASS** | — |
| `payments` | 10,000 | 10,000 | 0 | **PASS** | — |
| `returns` | 592 | 592 | 0 | **PASS** | — |
| `inventory_snapshots` | 96,000 | 96,000 | 0 | **PASS** | — |
| `web_events` | 30,000 | 30,000 | 0 | **PASS** | `nullable_customer_id_anonymous`: 8,507, `nullable_product_id_none`: 9,840 |

## 2. Standardization Rules Applied

- **Column names:** Converted to trimmed lowercase `snake_case`.
- **Identifiers:** Loaded as `string` (including `customers.phone`) to prevent numeric coercion.
- **Text casing:** Emails lowercased; IDs uppercased; cities/states/tiers/genders/statuses Title-Cased; whitespace trimmed and collapsed.
- **Sentinels:** Blank strings and placeholder tokens (`null`, `none`, `n/a`, `na`, `nan`, `-`) normalized to true `NULL`.
- **Dates & timestamps:** Parsed and formatted as ISO-8601 (`YYYY-MM-DD` / `YYYY-MM-DD HH:MM:SS`).
- **Derived fields added in `order_items_clean.csv`:** `gross_line_amount`, `net_line_amount` (rounded to 2 decimals).
- **Non-destructive DQ flags:**
  - `customers_clean.csv`: `dq_flag_underage_signup`, `dq_warning_notes`
  - `customer_updates_clean.csv`: `dq_flag_before_signup`, `dq_warning_notes`
  - `orders_clean.csv`: `dq_flag_before_signup`, `dq_warning_notes`
  - `products_clean.csv`: `dq_flag_negative_margin`, `dq_warning_notes`

## 3. Financial Baseline Check (Cleaned Layer)

- **Order items net sum:** 370,379,765.13
- **Payments total (all statuses):** 370,379,765.13
- **Difference:** 0.00
