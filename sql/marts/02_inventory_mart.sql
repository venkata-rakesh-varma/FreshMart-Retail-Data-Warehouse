-- =============================================================================
-- FreshMart Enterprise Retail Data Warehouse
-- Phase 8: Inventory Data Mart (PostgreSQL Views)
-- =============================================================================
-- IMPORTANT: Inventory quantity_on_hand is a SEMI-ADDITIVE measure!
--   - Valid to SUM across stores or products for a SINGLE snapshot_date.
--   - NEVER SUM across multiple snapshot dates (use AVG or latest snapshot!).
-- =============================================================================

CREATE OR REPLACE VIEW marts.vw_inventory_monthly_summary AS
SELECT
    d.year_month,
    d.full_date                                                     AS snapshot_date,
    COUNT(*)                                                        AS sku_store_positions,
    SUM(i.quantity_on_hand)                                         AS total_units_on_hand,
    ROUND(SUM(i.stock_value_at_cost), 2)                            AS total_stock_value_at_cost,
    ROUND(SUM(i.stock_value_at_retail), 2)                          AS total_stock_value_at_retail,
    SUM(CASE WHEN i.is_low_stock THEN 1 ELSE 0 END)                 AS low_stock_positions,
    SUM(CASE WHEN i.is_out_of_stock THEN 1 ELSE 0 END)              AS out_of_stock_positions,
    ROUND(
        SUM(CASE WHEN i.is_low_stock THEN 1 ELSE 0 END)::NUMERIC * 100
        / NULLIF(COUNT(*), 0),
        2
    )                                                               AS low_stock_pct
FROM dw.fact_inventory i
JOIN dw.dim_date d ON i.date_key = d.date_key
GROUP BY d.year_month, d.full_date
ORDER BY d.full_date;

CREATE OR REPLACE VIEW marts.vw_inventory_latest_by_store AS
WITH latest_date AS (
    SELECT MAX(date_key) AS max_date_key FROM dw.fact_inventory
)
SELECT
    s.store_id,
    s.store_name,
    s.city,
    s.state,
    s.store_type,
    d.full_date                                                     AS snapshot_date,
    COUNT(*)                                                        AS product_count,
    SUM(i.quantity_on_hand)                                         AS total_units_on_hand,
    ROUND(SUM(i.stock_value_at_cost), 2)                            AS stock_value_at_cost,
    SUM(CASE WHEN i.is_low_stock THEN 1 ELSE 0 END)                 AS low_stock_skus,
    SUM(CASE WHEN i.is_out_of_stock THEN 1 ELSE 0 END)              AS out_of_stock_skus
FROM dw.fact_inventory i
JOIN latest_date ld ON i.date_key = ld.max_date_key
JOIN dw.dim_date d  ON i.date_key = d.date_key
JOIN dw.dim_store s ON i.store_key = s.store_key
GROUP BY s.store_id, s.store_name, s.city, s.state, s.store_type, d.full_date
ORDER BY low_stock_skus DESC, total_units_on_hand ASC;

CREATE OR REPLACE VIEW marts.vw_inventory_low_stock_alerts AS
WITH latest_date AS (
    SELECT MAX(date_key) AS max_date_key FROM dw.fact_inventory
)
SELECT
    d.full_date                                                     AS snapshot_date,
    s.store_id,
    s.store_name,
    s.city,
    p.product_id,
    p.product_name,
    p.category,
    i.quantity_on_hand,
    i.reorder_level,
    (i.reorder_level - i.quantity_on_hand)                          AS shortage_units,
    i.is_out_of_stock
FROM dw.fact_inventory i
JOIN latest_date ld  ON i.date_key = ld.max_date_key
JOIN dw.dim_date d   ON i.date_key = d.date_key
JOIN dw.dim_store s  ON i.store_key = s.store_key
JOIN dw.dim_product p ON i.product_key = p.product_key
WHERE i.is_low_stock = TRUE
ORDER BY i.is_out_of_stock DESC, shortage_units DESC;

CREATE OR REPLACE VIEW marts.vw_inventory_product_demand AS
WITH latest_date AS (
    SELECT MAX(date_key) AS max_date_key FROM dw.fact_inventory
),
stock_now AS (
    SELECT
        product_key,
        SUM(quantity_on_hand) AS latest_total_stock
    FROM dw.fact_inventory
    JOIN latest_date ld ON date_key = ld.max_date_key
    GROUP BY product_key
),
sales_demand AS (
    SELECT
        product_key,
        SUM(CASE WHEN NOT is_cancelled THEN quantity ELSE 0 END) AS total_units_sold,
        ROUND(SUM(CASE WHEN NOT is_cancelled THEN net_amount ELSE 0 END), 2) AS total_net_revenue
    FROM dw.fact_sales
    GROUP BY product_key
)
SELECT
    p.product_id,
    p.product_name,
    p.category,
    p.brand,
    COALESCE(sd.total_units_sold, 0)                                AS total_units_sold,
    COALESCE(sd.total_net_revenue, 0)                               AS total_net_revenue,
    COALESCE(sn.latest_total_stock, 0)                              AS latest_total_stock,
    ROUND(
        COALESCE(sd.total_units_sold, 0)::NUMERIC
        / NULLIF(COALESCE(sn.latest_total_stock, 0), 0),
        2
    )                                                               AS demand_to_stock_ratio
FROM dw.dim_product p
LEFT JOIN sales_demand sd ON p.product_key = sd.product_key
LEFT JOIN stock_now sn    ON p.product_key = sn.product_key
ORDER BY demand_to_stock_ratio DESC NULLS LAST;
