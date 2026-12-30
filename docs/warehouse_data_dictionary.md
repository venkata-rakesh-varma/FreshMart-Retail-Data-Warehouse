# FreshMart Warehouse Data Dictionary

## Dimensions (`dw` schema)

### `dw.dim_date` (2,922 rows | `2020-01-01` to `2027-12-31`)
| Column | Type | Description |
|---|---|---|
| `date_key` | `INTEGER` (PK) | Smart surrogate key (`YYYYMMDD`) |
| `full_date` | `DATE` (UNIQUE) | Calendar date |
| `day_of_week`, `day_name` | `SMALLINT`, `VARCHAR` | ISO weekday (1=Mon..7=Sun) and name |
| `week_of_year`, `month_number`, `month_name`, `year_month` | various | Calendar rollup attributes |
| `quarter_number`, `quarter_name`, `year_number` | various | Fiscal/calendar hierarchy |
| `is_weekend`, `is_month_end` | `BOOLEAN` | Analytical flags |

### `dw.dim_customer` (3,100 rows = 2,500 baseline + 600 SCD Type 2 versions)
| Column | Type | SCD Policy | Description |
|---|---|---|---|
| `customer_key` | `BIGSERIAL` (PK) | Surrogate | Unique version key |
| `customer_id` | `VARCHAR(20)` | Business Key | Source customer identifier |
| `customer_name`, `date_of_birth`, `gender`, `signup_date` | various | Fixed | Core profile attributes |
| `email`, `phone`, `loyalty_tier` | `VARCHAR` | **SCD Type 1** | Overwritten in place on current row |
| `city`, `state` | `VARCHAR(100)` | **SCD Type 2** | Tracked historically with version rows |
| `dq_flag_underage_signup` | `BOOLEAN` | Quality Flag | True for 76 synthetic underage signups |
| `effective_from`, `effective_to`, `is_current` | `TIMESTAMP`, `BOOLEAN` | SCD Metadata | Validity window (`9999-12-31 23:59:59` = open) |
| `record_hash`, `change_source` | `VARCHAR` | Audit | SHA-256 prefix hash of tracked attributes & source |

### `dw.dim_product` (200 rows | SCD Type 1)
`product_key` (PK), `product_id` (BK, UNIQUE), `product_name`, `category`, `brand`, `unit_price`, `cost_price`, `reorder_level`, `is_active`, `updated_at`.

### `dw.dim_store` (20 rows | SCD Type 1)
`store_key` (PK), `store_id` (BK, UNIQUE), `store_name`, `city`, `state`, `store_type`, `opened_date`, `updated_at`.

### `dw.dim_channel` (2 rows)
`channel_key` (PK), `channel_name` (`Online`, `In-Store`), `channel_group` (`Digital`, `Physical`).

### `dw.dim_payment_method` (5 rows)
`payment_method_key` (PK), `payment_method_name` (`UPI`, `Credit Card`, `Debit Card`, `Net Banking`, `Cash`), `is_digital`.

## Fact Tables (`dw` schema)
- **`dw.fact_sales`** (30,015 rows): `sales_key` (PK), `order_item_id` (UNIQUE), `order_id`, FKs (`date_key`, `customer_key`, `product_key`, `store_key`, `channel_key`), `order_timestamp`, `order_status`, `quantity`, `unit_price`, `unit_cost`, `discount_amount`, `gross_amount`, `net_amount`, `cost_amount`, `gross_margin_amount`, `is_cancelled`, `is_returned_order`, `dq_flag_before_signup`, `batch_id`, `loaded_at`.
- **`dw.fact_inventory`** (96,000 rows): `inventory_key` (PK), `inventory_snapshot_id` (UNIQUE), FKs (`date_key`, `store_key`, `product_key`), `quantity_on_hand`, `reorder_level`, `stock_value_at_cost`, `stock_value_at_retail`, `is_low_stock`, `is_out_of_stock`, `batch_id`, `loaded_at`.
- **`dw.fact_payments`** (10,000 rows): `payment_key` (PK), `payment_id` (UNIQUE), `order_id`, FKs (`date_key`, `customer_key`, `store_key`, `payment_method_key`), `payment_timestamp`, `payment_status`, `payment_amount`, `batch_id`, `loaded_at`.
- **`dw.fact_returns`** (592 rows): `return_key` (PK), `return_id` (UNIQUE), `order_id`, `order_item_id`, FKs (`date_key`, `customer_key`, `product_key`, `store_key`), `return_quantity`, `refund_amount`, `return_reason`, `return_status`, `batch_id`, `loaded_at`.
