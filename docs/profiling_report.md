# FreshMart Retail Data Warehouse — Phase 1 Profiling Report

- **Generated at:** 2026-12-30 22:19:26
- **Source directory:** `data/raw` (read-only)
- **Datasets profiled:** 10
- **Total rows across all CSVs:** 179,927
- **Total raw size:** 8,687.17 KB

## 1. Structural Overview

| Dataset | File | Rows | Cols | File Size (KB) | Memory (KB) | Primary Key | PK Valid | Exact Dup Rows |
|---|---|---:|---:|---:|---:|---|---|---:|
| `customers` | `customers.csv` | 2,500 | 10 | 270.7 | 1,318.1 | `customer_id` | **PASS** | 0 |
| `customer_updates` | `customer_updates.csv` | 600 | 7 | 42.0 | 238.9 | `update_id` | **PASS** | 0 |
| `products` | `products.csv` | 200 | 8 | 11.8 | 49.6 | `product_id` | **PASS** | 0 |
| `stores` | `stores.csv` | 20 | 6 | 1.3 | 7.0 | `store_id` | **PASS** | 0 |
| `orders` | `orders.csv` | 10,000 | 6 | 566.6 | 3,379.1 | `order_id` | **PASS** | 0 |
| `order_items` | `order_items.csv` | 30,015 | 6 | 1,160.7 | 5,627.9 | `order_item_id` | **PASS** | 0 |
| `payments` | `payments.csv` | 10,000 | 6 | 581.5 | 2,917.9 | `payment_id` | **PASS** | 0 |
| `returns` | `returns.csv` | 592 | 8 | 39.9 | 209.8 | `return_id` | **PASS** | 0 |
| `inventory_snapshots` | `inventory_snapshots.csv` | 96,000 | 6 | 3,809.6 | 22,687.6 | `inventory_snapshot_id` | **PASS** | 0 |
| `web_events` | `web_events.csv` | 30,000 | 8 | 2,203.2 | 13,148.6 | `event_id` | **PASS** | 0 |

## 2. Candidate / Natural Key Uniqueness Checks

| Dataset | Key Columns | Duplicate Rows Involved | Unique |
|---|---|---:|---|
| `customers` | `email` | 0 | **PASS** |
| `products` | `product_name` | 0 | **PASS** |
| `stores` | `store_name` | 0 | **PASS** |
| `order_items` | `order_id`, `product_id` | 0 | **PASS** |
| `payments` | `order_id` | 0 | **PASS** |
| `inventory_snapshots` | `snapshot_date`, `store_id`, `product_id` | 0 | **PASS** |

## 3. Relationship (Foreign-Key) Validation

| Relationship | Nullable | Total Rows | Null FKs | Orphan Count | Status |
|---|---|---:|---:|---:|---|
| `orders.customer_id -> customers.customer_id` | No | 10,000 | 0 | 0 | **PASS** |
| `orders.store_id -> stores.store_id` | No | 10,000 | 0 | 0 | **PASS** |
| `order_items.order_id -> orders.order_id` | No | 30,015 | 0 | 0 | **PASS** |
| `order_items.product_id -> products.product_id` | No | 30,015 | 0 | 0 | **PASS** |
| `payments.order_id -> orders.order_id` | No | 10,000 | 0 | 0 | **PASS** |
| `returns.order_id -> orders.order_id` | No | 592 | 0 | 0 | **PASS** |
| `returns.order_item_id -> order_items.order_item_id` | No | 592 | 0 | 0 | **PASS** |
| `customer_updates.customer_id -> customers.customer_id` | No | 600 | 0 | 0 | **PASS** |
| `inventory_snapshots.store_id -> stores.store_id` | No | 96,000 | 0 | 0 | **PASS** |
| `inventory_snapshots.product_id -> products.product_id` | No | 96,000 | 0 | 0 | **PASS** |
| `web_events.customer_id -> customers.customer_id` | Yes | 30,000 | 8,507 | 0 | **PASS** |
| `web_events.product_id -> products.product_id` | Yes | 30,000 | 9,840 | 0 | **PASS** |

## 4. Business-Rule Validation

| Dataset | Rule | Count | Severity | Status | Notes |
|---|---|---:|---|---|---|
| `customers` | Valid email format | 0 | ERROR | **PASS** | — |
| `customers` | Phone is 10 numeric digits | 0 | ERROR | **PASS** | — |
| `customers` | date_of_birth < signup_date | 0 | ERROR | **PASS** | — |
| `customers` | Customer age at signup >= 13 years | 76 | WARNING | **WARNING** | — |
| `customer_updates` | old_value != new_value | 0 | WARNING | **PASS** | — |
| `customer_updates` | effective_timestamp >= customer.signup_date | 33 | WARNING | **WARNING** | Synthetic update events may precede signup_date; inspect before SCD2. |
| `customer_updates` | old_value matches baseline customers attribute (single-step check) | 0 | INFO | **PASS** | Multiple sequential updates per customer naturally cause subsequent old_values to differ from baseline. |
| `products` | unit_price > 0 | 0 | ERROR | **PASS** | — |
| `products` | cost_price > 0 | 0 | ERROR | **PASS** | — |
| `products` | unit_price >= cost_price (non-negative margin) | 0 | WARNING | **PASS** | — |
| `products` | reorder_level >= 0 | 0 | ERROR | **PASS** | — |
| `stores` | opened_date not in future | 0 | WARNING | **PASS** | — |
| `orders` | order_timestamp >= customer.signup_date | 1,331 | WARNING | **WARNING** | Common synthetic-data quirk when dates are sampled independently. |
| `orders` | order_timestamp >= store.opened_date | 0 | WARNING | **PASS** | Check whether orders exist before a store opened. |
| `order_items` | quantity > 0 | 0 | ERROR | **PASS** | — |
| `order_items` | unit_price > 0 | 0 | ERROR | **PASS** | — |
| `order_items` | discount_amount >= 0 | 0 | ERROR | **PASS** | — |
| `order_items` | discount_amount <= quantity * unit_price | 0 | ERROR | **PASS** | — |
| `order_items` | order_items.unit_price matches products.unit_price | 0 | INFO | **PASS** | Differences may reflect historical price changes or promotions. |
| `orders` | Every order has at least 1 order_item | 0 | ERROR | **PASS** | — |
| `payments` | payment_amount >= 0 | 0 | ERROR | **PASS** | — |
| `payments` | payment_amount matches sum(order_items net_line_amount) within 0.05 | 0 | WARNING | **PASS** | Max absolute difference: 0.00 |
| `payments` | payment_timestamp >= order_timestamp | 0 | WARNING | **PASS** | — |
| `payments` | Cancelled orders with payment_status = Paid | 0 | INFO | **PASS** | Important business-logic finding for revenue recognition & refund analysis. |
| `returns` | return_quantity > 0 | 0 | ERROR | **PASS** | — |
| `returns` | refund_amount >= 0 | 0 | ERROR | **PASS** | — |
| `returns` | returns.order_id matches order_items.order_id | 0 | ERROR | **PASS** | — |
| `returns` | return_quantity <= order_items.quantity | 0 | ERROR | **PASS** | — |
| `returns` | refund_amount <= order_items net_line_amount | 0 | WARNING | **PASS** | — |
| `returns` | return_date >= order_timestamp date | 0 | WARNING | **PASS** | — |
| `returns` | Multiple return rows for same order_item_id | 0 | INFO | **PASS** | Check cumulative return_quantity if multiple partial returns exist. |
| `inventory_snapshots` | quantity_on_hand >= 0 | 0 | ERROR | **PASS** | — |
| `inventory_snapshots` | reorder_level >= 0 | 0 | ERROR | **PASS** | — |
| `inventory_snapshots` | Low-stock snapshots (quantity_on_hand <= reorder_level) | 8,273 | INFO | **INFO** | Zero-stock snapshots: 795; Total snapshots: 96000 |
| `inventory_snapshots` | Complete snapshot grid (dates x stores x products) | 0 | INFO | **PASS** | Dates=24, Stores=20, Products=200, Expected=96000, Actual=96000 |
| `web_events` | Anonymous web events (null customer_id) | 8,507 | INFO | **INFO** | 28.36% of web events are anonymous (expected nullable FK). |
| `web_events` | Web events without product_id | 9,840 | INFO | **INFO** | 32.80% of web events have no product_id (expected nullable FK). |

## 5. Detailed Dataset Profiles

### 5.1 `customers` (`customers.csv`)

#### Columns, Types & Null Analysis

| Column | Dtype | Nulls | Null % | Distinct | Sentinels | Lead/Trail Spaces | Sample Values |
|---|---|---:|---:|---:|---:|---:|---|
| `customer_id` | `str` | 0 | 0.00% | 2,500 | 0 | 0 | `C00001, C00002, C00003` |
| `customer_name` | `str` | 0 | 0.00% | 280 | 0 | 0 | `Vihaan Mohan, Vivaan Nair, Neha Kumar` |
| `email` | `str` | 0 | 0.00% | 2,500 | 0 | 0 | `customer00001@example.com, customer00002@example.com, customer00003@example.com` |
| `phone` | `int64` | 0 | 0.00% | 2,500 | 0 | 0 | `9803410709, 9899100857, 9161128001` |
| `date_of_birth` | `str` | 0 | 0.00% | 2,321 | 0 | 0 | `1985-03-24, 1979-05-02, 2001-02-18` |
| `gender` | `str` | 0 | 0.00% | 3 | 0 | 0 | `Male, Male, Male` |
| `city` | `str` | 0 | 0.00% | 10 | 0 | 0 | `Pune, Chennai, Vijayawada` |
| `state` | `str` | 0 | 0.00% | 6 | 0 | 0 | `Maharashtra, Tamil Nadu, Andhra Pradesh` |
| `signup_date` | `str` | 0 | 0.00% | 1,358 | 0 | 0 | `2024-03-21, 2021-04-27, 2025-11-07` |
| `loyalty_tier` | `str` | 0 | 0.00% | 4 | 0 | 0 | `Bronze, Silver, Gold` |

#### Date / Timestamp Ranges

| Column | Invalid Dates | Min Date | Max Date |
|---|---:|---|---|
| `date_of_birth` | 0 | 1970-01-05 00:00:00 | 2011-01-21 00:00:00 |
| `signup_date` | 0 | 2021-01-01 00:00:00 | 2025-12-27 00:00:00 |

#### Numerical Profiling

| Column | Min | P25 | Median | Mean | P75 | Max | Std | Zeros | Negatives |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `phone` | 9100890994.0 | 9327211335.5 | 9561231660.0 | 9556204714.9532 | 9777355947.75 | 9999952530.0 | 261596227.7135 | 0 | 0 |

#### Categorical Distributions (Top 15)

- **`gender`:** `Male`: 1,252, `Female`: 1,170, `Other`: 78
- **`state`:** `Andhra Pradesh`: 528, `Maharashtra`: 525, `Tamil Nadu`: 501, `Karnataka`: 456, `Kerala`: 253, `Telangana`: 237
- **`loyalty_tier`:** `Bronze`: 1,142, `Silver`: 785, `Gold`: 415, `Platinum`: 158

### 5.2 `customer_updates` (`customer_updates.csv`)

#### Columns, Types & Null Analysis

| Column | Dtype | Nulls | Null % | Distinct | Sentinels | Lead/Trail Spaces | Sample Values |
|---|---|---:|---:|---:|---:|---:|---|
| `update_id` | `str` | 0 | 0.00% | 600 | 0 | 0 | `CU00131, CU00222, CU00578` |
| `customer_id` | `str` | 0 | 0.00% | 600 | 0 | 0 | `C00140, C00785, C02100` |
| `effective_timestamp` | `str` | 0 | 0.00% | 401 | 0 | 0 | `2025-01-03 00:00:00, 2025-01-03 00:00:00, 2025-01-04 00:00:00` |
| `attribute_name` | `str` | 0 | 0.00% | 1 | 0 | 0 | `city, city, city` |
| `old_value` | `str` | 0 | 0.00% | 10 | 0 | 0 | `Bengaluru, Mysuru, Mumbai` |
| `new_value` | `str` | 0 | 0.00% | 10 | 0 | 0 | `Visakhapatnam, Pune, Vijayawada` |
| `change_source` | `str` | 0 | 0.00% | 3 | 0 | 0 | `Call Centre, Customer Portal, Store Update` |

#### Date / Timestamp Ranges

| Column | Invalid Dates | Min Date | Max Date |
|---|---:|---|---|
| `effective_timestamp` | 0 | 2025-01-03 00:00:00 | 2026-11-29 00:00:00 |

#### Categorical Distributions (Top 15)

- **`attribute_name`:** `city`: 600
- **`change_source`:** `Customer Portal`: 211, `Store Update`: 201, `Call Centre`: 188

### 5.3 `products` (`products.csv`)

#### Columns, Types & Null Analysis

| Column | Dtype | Nulls | Null % | Distinct | Sentinels | Lead/Trail Spaces | Sample Values |
|---|---|---:|---:|---:|---:|---:|---|
| `product_id` | `str` | 0 | 0.00% | 200 | 0 | 0 | `P0001, P0002, P0003` |
| `product_name` | `str` | 0 | 0.00% | 200 | 0 | 0 | `Rice 1, Cooking Oil 1, Flour 1` |
| `category` | `str` | 0 | 0.00% | 5 | 0 | 0 | `Groceries, Groceries, Groceries` |
| `brand` | `str` | 0 | 0.00% | 5 | 0 | 0 | `DailyChoice, DailyChoice, UrbanLeaf` |
| `unit_price` | `float64` | 0 | 0.00% | 199 | 0 | 0 | `8272.81, 7409.0, 5532.49` |
| `cost_price` | `float64` | 0 | 0.00% | 200 | 0 | 0 | `4541.14, 5327.45, 4428.73` |
| `reorder_level` | `int64` | 0 | 0.00% | 50 | 0 | 0 | `56, 29, 39` |
| `is_active` | `bool` | 0 | 0.00% | 1 | 0 | 0 | `True, True, True` |

#### Numerical Profiling

| Column | Min | P25 | Median | Mean | P75 | Max | Std | Zeros | Negatives |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `unit_price` | 64.36 | 2257.4925 | 4254.385 | 4301.4628 | 6518.625 | 8451.44 | 2455.363 | 0 | 0 |
| `cost_price` | 48.55 | 1475.005 | 2681.75 | 2809.9934 | 4213.3925 | 6467.1 | 1624.7401 | 0 | 0 |
| `reorder_level` | 10.0 | 22.75 | 35.0 | 34.765 | 47.0 | 59.0 | 14.434 | 0 | 0 |

#### Categorical Distributions (Top 15)

- **`category`:** `Groceries`: 40, `Electronics`: 40, `Home & Kitchen`: 40, `Fashion`: 40, `Personal Care`: 40
- **`brand`:** `Nova`: 52, `UrbanLeaf`: 39, `DailyChoice`: 38, `HomePro`: 36, `BrightWay`: 35
- **`is_active`:** `True`: 200

### 5.4 `stores` (`stores.csv`)

#### Columns, Types & Null Analysis

| Column | Dtype | Nulls | Null % | Distinct | Sentinels | Lead/Trail Spaces | Sample Values |
|---|---|---:|---:|---:|---:|---:|---|
| `store_id` | `str` | 0 | 0.00% | 20 | 0 | 0 | `S001, S002, S003` |
| `store_name` | `str` | 0 | 0.00% | 20 | 0 | 0 | `FreshMart Hyderabad 1, FreshMart Vijayawada 1, FreshMart Visakhapatnam 1` |
| `city` | `str` | 0 | 0.00% | 10 | 0 | 0 | `Hyderabad, Vijayawada, Visakhapatnam` |
| `state` | `str` | 0 | 0.00% | 6 | 0 | 0 | `Telangana, Andhra Pradesh, Andhra Pradesh` |
| `store_type` | `str` | 0 | 0.00% | 3 | 0 | 0 | `Flagship, Standard, Mall` |
| `opened_date` | `str` | 0 | 0.00% | 20 | 0 | 0 | `2018-06-10, 2021-10-25, 2021-03-24` |

#### Date / Timestamp Ranges

| Column | Invalid Dates | Min Date | Max Date |
|---|---:|---|---|
| `opened_date` | 0 | 2018-06-04 00:00:00 | 2022-10-23 00:00:00 |

#### Categorical Distributions (Top 15)

- **`state`:** `Andhra Pradesh`: 4, `Karnataka`: 4, `Tamil Nadu`: 4, `Maharashtra`: 4, `Telangana`: 2, `Kerala`: 2
- **`store_type`:** `Standard`: 12, `Mall`: 6, `Flagship`: 2

### 5.5 `orders` (`orders.csv`)

#### Columns, Types & Null Analysis

| Column | Dtype | Nulls | Null % | Distinct | Sentinels | Lead/Trail Spaces | Sample Values |
|---|---|---:|---:|---:|---:|---:|---|
| `order_id` | `str` | 0 | 0.00% | 10,000 | 0 | 0 | `O000001, O000002, O000003` |
| `customer_id` | `str` | 0 | 0.00% | 2,455 | 0 | 0 | `C02365, C01240, C01583` |
| `order_timestamp` | `str` | 0 | 0.00% | 9,957 | 0 | 0 | `2026-04-20 19:36:00, 2025-11-03 14:22:00, 2026-11-28 12:34:00` |
| `store_id` | `str` | 0 | 0.00% | 20 | 0 | 0 | `S001, S008, S010` |
| `channel` | `str` | 0 | 0.00% | 2 | 0 | 0 | `Online, Online, Online` |
| `order_status` | `str` | 0 | 0.00% | 5 | 0 | 0 | `Shipped, Delivered, Delivered` |

#### Date / Timestamp Ranges

| Column | Invalid Dates | Min Date | Max Date |
|---|---:|---|---|
| `order_timestamp` | 0 | 2024-01-01 10:23:00 | 2026-12-15 21:09:00 |

#### Categorical Distributions (Top 15)

- **`channel`:** `In-Store`: 5,793, `Online`: 4,207
- **`order_status`:** `Delivered`: 7,622, `Shipped`: 975, `Processing`: 723, `Cancelled`: 410, `Returned`: 270

### 5.6 `order_items` (`order_items.csv`)

#### Columns, Types & Null Analysis

| Column | Dtype | Nulls | Null % | Distinct | Sentinels | Lead/Trail Spaces | Sample Values |
|---|---|---:|---:|---:|---:|---:|---|
| `order_item_id` | `str` | 0 | 0.00% | 30,015 | 0 | 0 | `OI0000001, OI0000002, OI0000003` |
| `order_id` | `str` | 0 | 0.00% | 10,000 | 0 | 0 | `O000001, O000001, O000001` |
| `product_id` | `str` | 0 | 0.00% | 200 | 0 | 0 | `P0169, P0156, P0117` |
| `quantity` | `int64` | 0 | 0.00% | 5 | 0 | 0 | `3, 2, 3` |
| `unit_price` | `float64` | 0 | 0.00% | 199 | 0 | 0 | `4676.94, 689.87, 1277.18` |
| `discount_amount` | `float64` | 0 | 0.00% | 2,158 | 0 | 0 | `0.0, 68.99, 383.15` |

#### Numerical Profiling

| Column | Min | P25 | Median | Mean | P75 | Max | Std | Zeros | Negatives |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `quantity` | 1.0 | 2.0 | 3.0 | 3.02 | 4.0 | 5.0 | 1.4129 | 0 | 0 |
| `unit_price` | 64.36 | 2238.87 | 4233.77 | 4289.641 | 6513.91 | 8451.44 | 2446.2096 | 0 | 0 |
| `discount_amount` | 0.0 | 0.0 | 139.27 | 620.2408 | 862.29 | 6338.58 | 976.394 | 13,408 | 0 |

### 5.7 `payments` (`payments.csv`)

#### Columns, Types & Null Analysis

| Column | Dtype | Nulls | Null % | Distinct | Sentinels | Lead/Trail Spaces | Sample Values |
|---|---|---:|---:|---:|---:|---:|---|
| `payment_id` | `str` | 0 | 0.00% | 10,000 | 0 | 0 | `PAY000001, PAY000002, PAY000003` |
| `order_id` | `str` | 0 | 0.00% | 10,000 | 0 | 0 | `O000001, O000002, O000003` |
| `payment_timestamp` | `str` | 0 | 0.00% | 9,957 | 0 | 0 | `2026-04-20 19:36:00, 2025-11-03 14:22:00, 2026-11-28 12:34:00` |
| `payment_method` | `str` | 0 | 0.00% | 5 | 0 | 0 | `UPI, UPI, Credit Card` |
| `payment_amount` | `float64` | 0 | 0.00% | 9,497 | 0 | 0 | `56775.14, 61273.96, 51557.53` |
| `payment_status` | `str` | 0 | 0.00% | 3 | 0 | 0 | `Paid, Paid, Paid` |

#### Date / Timestamp Ranges

| Column | Invalid Dates | Min Date | Max Date |
|---|---:|---|---|
| `payment_timestamp` | 0 | 2024-01-01 10:23:00 | 2026-12-15 21:09:00 |

#### Numerical Profiling

| Column | Min | P25 | Median | Mean | P75 | Max | Std | Zeros | Negatives |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `payment_amount` | 54.71 | 17575.63 | 33810.465 | 37037.9765 | 52671.405 | 138465.28 | 24271.9031 | 0 | 0 |

#### Categorical Distributions (Top 15)

- **`payment_method`:** `UPI`: 3,877, `Credit Card`: 1,952, `Debit Card`: 1,765, `Cash`: 1,610, `Net Banking`: 796
- **`payment_status`:** `Paid`: 9,320, `Failed`: 410, `Refunded`: 270

### 5.8 `returns` (`returns.csv`)

#### Columns, Types & Null Analysis

| Column | Dtype | Nulls | Null % | Distinct | Sentinels | Lead/Trail Spaces | Sample Values |
|---|---|---:|---:|---:|---:|---:|---|
| `return_id` | `str` | 0 | 0.00% | 592 | 0 | 0 | `R000001, R000002, R000003` |
| `order_id` | `str` | 0 | 0.00% | 576 | 0 | 0 | `O008841, O001524, O006775` |
| `order_item_id` | `str` | 0 | 0.00% | 592 | 0 | 0 | `OI0026562, OI0004651, OI0020445` |
| `return_date` | `str` | 0 | 0.00% | 463 | 0 | 0 | `2024-07-07, 2026-08-03, 2025-08-09` |
| `return_quantity` | `int64` | 0 | 0.00% | 5 | 0 | 0 | `2, 1, 1` |
| `refund_amount` | `float64` | 0 | 0.00% | 528 | 0 | 0 | `2868.85, 1695.75, 2779.68` |
| `return_reason` | `str` | 0 | 0.00% | 5 | 0 | 0 | `Damaged, Quality Issue, Quality Issue` |
| `return_status` | `str` | 0 | 0.00% | 2 | 0 | 0 | `Completed, Completed, Completed` |

#### Date / Timestamp Ranges

| Column | Invalid Dates | Min Date | Max Date |
|---|---:|---|---|
| `return_date` | 0 | 2024-01-09 00:00:00 | 2027-01-05 00:00:00 |

#### Numerical Profiling

| Column | Min | P25 | Median | Mean | P75 | Max | Std | Zeros | Negatives |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `return_quantity` | 1.0 | 1.0 | 2.0 | 2.0794 | 3.0 | 5.0 | 1.2114 | 0 | 0 |
| `refund_amount` | 61.14 | 2961.0675 | 6387.53 | 8321.6452 | 11993.925 | 40300.5 | 7128.2731 | 0 | 0 |

#### Categorical Distributions (Top 15)

- **`return_reason`:** `Size Issue`: 131, `Wrong Item`: 128, `Quality Issue`: 116, `Damaged`: 109, `Not as Expected`: 108
- **`return_status`:** `Completed`: 437, `Approved`: 155

### 5.9 `inventory_snapshots` (`inventory_snapshots.csv`)

#### Columns, Types & Null Analysis

| Column | Dtype | Nulls | Null % | Distinct | Sentinels | Lead/Trail Spaces | Sample Values |
|---|---|---:|---:|---:|---:|---:|---|
| `inventory_snapshot_id` | `str` | 0 | 0.00% | 96,000 | 0 | 0 | `INV00000001, INV00000002, INV00000003` |
| `snapshot_date` | `str` | 0 | 0.00% | 24 | 0 | 0 | `2025-01-31, 2025-02-28, 2025-03-31` |
| `store_id` | `str` | 0 | 0.00% | 20 | 0 | 0 | `S001, S001, S001` |
| `product_id` | `str` | 0 | 0.00% | 200 | 0 | 0 | `P0001, P0001, P0001` |
| `quantity_on_hand` | `int64` | 0 | 0.00% | 285 | 0 | 0 | `64, 62, 36` |
| `reorder_level` | `int64` | 0 | 0.00% | 50 | 0 | 0 | `56, 56, 56` |

#### Date / Timestamp Ranges

| Column | Invalid Dates | Min Date | Max Date |
|---|---:|---|---|
| `snapshot_date` | 0 | 2025-01-31 00:00:00 | 2026-12-31 00:00:00 |

#### Numerical Profiling

| Column | Min | P25 | Median | Mean | P75 | Max | Std | Zeros | Negatives |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `quantity_on_hand` | 0.0 | 78.0 | 134.0 | 134.5571 | 192.0 | 284.0 | 68.9856 | 795 | 0 |
| `reorder_level` | 10.0 | 22.75 | 35.0 | 34.765 | 47.0 | 59.0 | 14.398 | 0 | 0 |

### 5.10 `web_events` (`web_events.csv`)

#### Columns, Types & Null Analysis

| Column | Dtype | Nulls | Null % | Distinct | Sentinels | Lead/Trail Spaces | Sample Values |
|---|---|---:|---:|---:|---:|---:|---|
| `event_id` | `str` | 0 | 0.00% | 30,000 | 0 | 0 | `WE0000001, WE0000002, WE0000003` |
| `session_id` | `str` | 0 | 0.00% | 11,008 | 0 | 0 | `SES006814, SES002741, SES007640` |
| `customer_id` | `str` | 8,507 | 28.36% | 2,500 | 0 | 0 | `C01564, C01462, C00235` |
| `event_timestamp` | `str` | 0 | 0.00% | 29,993 | 0 | 0 | `2025-04-14 11:43:12, 2024-08-23 04:59:55, 2024-06-02 06:54:57` |
| `event_type` | `str` | 0 | 0.00% | 6 | 0 | 0 | `product_view, product_view, purchase` |
| `product_id` | `str` | 9,840 | 32.80% | 200 | 0 | 0 | `P0101, P0048, P0088` |
| `device_type` | `str` | 0 | 0.00% | 3 | 0 | 0 | `Desktop, Mobile, Mobile` |
| `source` | `str` | 0 | 0.00% | 5 | 0 | 0 | `Search, Email, Search` |

#### Date / Timestamp Ranges

| Column | Invalid Dates | Min Date | Max Date |
|---|---:|---|---|
| `event_timestamp` | 0 | 2024-01-01 00:00:10 | 2026-12-14 23:04:58 |

#### Categorical Distributions (Top 15)

- **`event_type`:** `page_view`: 9,665, `product_view`: 8,976, `add_to_cart`: 3,954, `search`: 3,565, `purchase`: 2,350, `remove_from_cart`: 1,490
- **`device_type`:** `Mobile`: 20,348, `Desktop`: 8,218, `Tablet`: 1,434
- **`source`:** `Email`: 6,093, `Direct`: 6,087, `Social`: 5,960, `Search`: 5,933, `Referral`: 5,927
