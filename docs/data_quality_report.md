# FreshMart Retail Data Warehouse — Data Quality Report (Staging Layer)

- **Batch ID:** `DQ_BATCH_001`
- **Backend:** `postgresql`
- **Checked at:** 2026-12-30 22:19:53
- **Total checks executed:** 42
- **PASS:** 39 | **WARNING:** 3 | **FAIL:** 0

| Table | Check | Type | Severity | Total | Failed | Pass % | Status | Details |
|---|---|---|---|---:|---:|---:|---|---|
| `stg_customers` | `pk_not_null:customer_id` | MANDATORY | ERROR | 2,500 | 0 | 100.00% | **PASS** | — |
| `stg_customers` | `pk_unique:customer_id` | UNIQUENESS | ERROR | 2,500 | 0 | 100.00% | **PASS** | — |
| `stg_customer_updates` | `pk_not_null:update_id` | MANDATORY | ERROR | 600 | 0 | 100.00% | **PASS** | — |
| `stg_customer_updates` | `pk_unique:update_id` | UNIQUENESS | ERROR | 600 | 0 | 100.00% | **PASS** | — |
| `stg_products` | `pk_not_null:product_id` | MANDATORY | ERROR | 200 | 0 | 100.00% | **PASS** | — |
| `stg_products` | `pk_unique:product_id` | UNIQUENESS | ERROR | 200 | 0 | 100.00% | **PASS** | — |
| `stg_stores` | `pk_not_null:store_id` | MANDATORY | ERROR | 20 | 0 | 100.00% | **PASS** | — |
| `stg_stores` | `pk_unique:store_id` | UNIQUENESS | ERROR | 20 | 0 | 100.00% | **PASS** | — |
| `stg_orders` | `pk_not_null:order_id` | MANDATORY | ERROR | 10,000 | 0 | 100.00% | **PASS** | — |
| `stg_orders` | `pk_unique:order_id` | UNIQUENESS | ERROR | 10,000 | 0 | 100.00% | **PASS** | — |
| `stg_order_items` | `pk_not_null:order_item_id` | MANDATORY | ERROR | 30,015 | 0 | 100.00% | **PASS** | — |
| `stg_order_items` | `pk_unique:order_item_id` | UNIQUENESS | ERROR | 30,015 | 0 | 100.00% | **PASS** | — |
| `stg_payments` | `pk_not_null:payment_id` | MANDATORY | ERROR | 10,000 | 0 | 100.00% | **PASS** | — |
| `stg_payments` | `pk_unique:payment_id` | UNIQUENESS | ERROR | 10,000 | 0 | 100.00% | **PASS** | — |
| `stg_returns` | `pk_not_null:return_id` | MANDATORY | ERROR | 592 | 0 | 100.00% | **PASS** | — |
| `stg_returns` | `pk_unique:return_id` | UNIQUENESS | ERROR | 592 | 0 | 100.00% | **PASS** | — |
| `stg_inventory_snapshots` | `pk_not_null:inventory_snapshot_id` | MANDATORY | ERROR | 96,000 | 0 | 100.00% | **PASS** | — |
| `stg_inventory_snapshots` | `pk_unique:inventory_snapshot_id` | UNIQUENESS | ERROR | 96,000 | 0 | 100.00% | **PASS** | — |
| `stg_web_events` | `pk_not_null:event_id` | MANDATORY | ERROR | 30,000 | 0 | 100.00% | **PASS** | — |
| `stg_web_events` | `pk_unique:event_id` | UNIQUENESS | ERROR | 30,000 | 0 | 100.00% | **PASS** | — |
| `stg_orders` | `fk:customer_id->stg_customers.customer_id` | REFERENTIAL_INTEGRITY | ERROR | 10,000 | 0 | 100.00% | **PASS** | — |
| `stg_orders` | `fk:store_id->stg_stores.store_id` | REFERENTIAL_INTEGRITY | ERROR | 10,000 | 0 | 100.00% | **PASS** | — |
| `stg_order_items` | `fk:order_id->stg_orders.order_id` | REFERENTIAL_INTEGRITY | ERROR | 30,015 | 0 | 100.00% | **PASS** | — |
| `stg_order_items` | `fk:product_id->stg_products.product_id` | REFERENTIAL_INTEGRITY | ERROR | 30,015 | 0 | 100.00% | **PASS** | — |
| `stg_payments` | `fk:order_id->stg_orders.order_id` | REFERENTIAL_INTEGRITY | ERROR | 10,000 | 0 | 100.00% | **PASS** | — |
| `stg_returns` | `fk:order_id->stg_orders.order_id` | REFERENTIAL_INTEGRITY | ERROR | 592 | 0 | 100.00% | **PASS** | — |
| `stg_returns` | `fk:order_item_id->stg_order_items.order_item_id` | REFERENTIAL_INTEGRITY | ERROR | 592 | 0 | 100.00% | **PASS** | — |
| `stg_customer_updates` | `fk:customer_id->stg_customers.customer_id` | REFERENTIAL_INTEGRITY | ERROR | 600 | 0 | 100.00% | **PASS** | — |
| `stg_inventory_snapshots` | `fk:store_id->stg_stores.store_id` | REFERENTIAL_INTEGRITY | ERROR | 96,000 | 0 | 100.00% | **PASS** | — |
| `stg_inventory_snapshots` | `fk:product_id->stg_products.product_id` | REFERENTIAL_INTEGRITY | ERROR | 96,000 | 0 | 100.00% | **PASS** | — |
| `stg_web_events` | `fk:customer_id->stg_customers.customer_id` | REFERENTIAL_INTEGRITY | ERROR | 30,000 | 0 | 100.00% | **PASS** | — |
| `stg_web_events` | `fk:product_id->stg_products.product_id` | REFERENTIAL_INTEGRITY | ERROR | 30,000 | 0 | 100.00% | **PASS** | — |
| `stg_order_items` | `quantity_positive` | BUSINESS_RULE | ERROR | 30,015 | 0 | 100.00% | **PASS** | — |
| `stg_order_items` | `unit_price_positive` | BUSINESS_RULE | ERROR | 30,015 | 0 | 100.00% | **PASS** | — |
| `stg_order_items` | `discount_within_gross` | BUSINESS_RULE | ERROR | 30,015 | 0 | 100.00% | **PASS** | — |
| `stg_products` | `unit_price_positive` | BUSINESS_RULE | ERROR | 200 | 0 | 100.00% | **PASS** | — |
| `stg_products` | `cost_price_positive` | BUSINESS_RULE | ERROR | 200 | 0 | 100.00% | **PASS** | — |
| `stg_inventory_snapshots` | `quantity_on_hand_non_negative` | BUSINESS_RULE | ERROR | 96,000 | 0 | 100.00% | **PASS** | — |
| `stg_payments` | `payment_matches_order_items_total` | RECONCILIATION | ERROR | 10,000 | 0 | 100.00% | **PASS** | — |
| `stg_customers` | `underage_signup_flag` | WARNING_FLAG | WARNING | 2,500 | 76 | 96.96% | **WARNING** | Preserved and flagged (not rejected). |
| `stg_customer_updates` | `update_before_signup_flag` | WARNING_FLAG | WARNING | 600 | 33 | 94.50% | **WARNING** | Preserved and flagged (not rejected). |
| `stg_orders` | `order_before_signup_flag` | WARNING_FLAG | WARNING | 10,000 | 1,331 | 86.69% | **WARNING** | Preserved and flagged (not rejected). |
