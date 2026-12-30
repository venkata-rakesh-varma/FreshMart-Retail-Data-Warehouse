# FreshMart Enterprise Star Schema Design (Phase 5)

## Star Schema Diagram

```mermaid
erDiagram
    dim_date ||--o{ fact_sales : date_key
    dim_customer ||--o{ fact_sales : customer_key
    dim_product ||--o{ fact_sales : product_key
    dim_store ||--o{ fact_sales : store_key
    dim_channel ||--o{ fact_sales : channel_key

    dim_date ||--o{ fact_inventory : date_key
    dim_store ||--o{ fact_inventory : store_key
    dim_product ||--o{ fact_inventory : product_key

    dim_date ||--o{ fact_payments : date_key
    dim_customer ||--o{ fact_payments : customer_key
    dim_store ||--o{ fact_payments : store_key
    dim_payment_method ||--o{ fact_payments : payment_method_key

    dim_date ||--o{ fact_returns : date_key
    dim_customer ||--o{ fact_returns : customer_key
    dim_product ||--o{ fact_returns : product_key
    dim_store ||--o{ fact_returns : store_key
```

## Modeling Decisions (Star vs. Snowflake)
We chose a **Star Schema** (denormalized dimensions) rather than a Snowflake Schema:
- **Simpler queries & faster BI:** Fewer joins in SQL and Power BI DirectQuery/Import.
- **Storage is negligible** for 2,500 customers / 200 products / 20 stores.
- **Conformed dimensions** (`dim_date`, `dim_customer`, `dim_product`, `dim_store`) are shared across all four fact tables, enabling consistent drill-across analytics.

## Fact Table Grains & Additivity

| Fact Table | Grain (1 row per...) | Business Key | Measure Type | Rows Loaded |
|---|---|---|---|---:|
| `dw.fact_sales` | Order line item | `order_item_id` | Additive (`quantity`, `gross_amount`, `discount_amount`, `net_amount`, `cost_amount`, `gross_margin_amount`) | 30,015 |
| `dw.fact_inventory` | Store × Product × Month-End Date | `inventory_snapshot_id` | **Semi-additive** (`quantity_on_hand`, stock values — never sum across dates!) | 96,000 |
| `dw.fact_payments` | Order payment | `payment_id` | Additive (`payment_amount`) | 10,000 |
| `dw.fact_returns` | Returned order-item event | `return_id` | Additive (`return_quantity`, `refund_amount`) | 592 |

## Hierarchies
- **Date:** `year_number` → `quarter_name` → `year_month` → `full_date`
- **Product:** `category` → `brand` → `product_name`
- **Store / Geography:** `state` → `city` → `store_type` → `store_name`
- **Customer:** `state` → `city` → `loyalty_tier` → `customer_name`
