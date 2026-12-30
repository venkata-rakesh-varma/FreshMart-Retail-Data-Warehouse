# FreshMart ETL, Incremental Loading & SCD Documentation (Phases 6 & 7)

## Pipeline Execution Sequence
Implemented in [etl_warehouse.py](file:///e:/dwe/src/warehouse/etl_warehouse.py) and orchestrated by [run_pipeline.py](file:///e:/dwe/src/run_pipeline.py):

| Run | Batch ID | Load Type | Verified Results |
|---|---|---|---|
| **Run 1** | `ETL_RUN1_FULL` | Full / Baseline | Dimensions seeded (`dim_date`: 2,922, `dim_product`: 200, `dim_store`: 20, `dim_customer`: 2,500, `dim_channel`: 2, `dim_payment_method`: 5) + `fact_sales` through `2025-12-31`: **20,178 rows** |
| **Run 2** | `ETL_RUN2_INC1` | Incremental #1 | **328** SCD Type 2 customer city/state updates (2025) + **4,912** `fact_sales` rows (H1 2026) |
| **Run 3** | `ETL_RUN3_INC2` | Incremental #2 | **272** SCD Type 2 updates (2026) + **4,925** `fact_sales` rows (H2 2026) + `fact_payments` (10,000) + `fact_returns` (592) + `fact_inventory` (96,000) |
| **Run 4** | `ETL_RUN4_IDEMPOTENCY` | Re-run Test | **0** SCD Type 2 inserts, **0** `fact_sales` inserts (100% idempotent!) |

**Exact Totals Check:**
- `dim_customer`: `2,500 + 328 + 272 = 3,100` rows (`2,500` current, `600` historical versions)
- `fact_sales`: `20,178 + 4,912 + 4,925 = 30,015` rows (exact match with `order_items.csv`)

## SCD Type 1 vs. SCD Type 2 Trade-offs
| Strategy | Attributes | Behavior | Trade-off |
|---|---|---|---|
| **SCD Type 1** | `email`, `phone`, `loyalty_tier` | Overwrites current row in place (`apply_customer_scd1_update`) | Simple, small table, no history preserved |
| **SCD Type 2** | `city`, `state` | Closes prior row (`effective_to = ts - 1s`, `is_current = FALSE`), inserts new row (`is_current = TRUE`) | Preserves exact point-in-time history for accurate geographic sales attribution; slightly larger dimension & requires surrogate-key point-in-time lookup |

## Watermark Management & Idempotency
- **`dw.etl_watermarks`** stores the last processed timestamp per pipeline (`dim_customer_scd2`, `fact_sales`).
- **Idempotency** is guaranteed at two levels:
  1. Application check: skips any existing natural key (`order_item_id`, `payment_id`, `return_id`, `inventory_snapshot_id`, or `(customer_id, effective_from, city)`).
  2. Database check: `UNIQUE` constraints + partial unique index `uq_dim_cust_one_current` in PostgreSQL.
