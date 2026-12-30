-- =============================================================================
-- FreshMart Enterprise Retail Data Warehouse
-- Phase 8: Sales Data Mart (PostgreSQL Views)
-- =============================================================================
-- IMPORTANT BUSINESS LOGIC (Avoid double counting):
--   - Cancelled orders (order_status = 'Cancelled') are EXCLUDED from realized
--     revenue metrics (gross_revenue, net_order_revenue, aov).
--   - Returns are aggregated at order_item_id level in a CTE before joining
--     to fact_sales to guarantee zero fan-out duplication.
-- =============================================================================

CREATE OR REPLACE VIEW marts.vw_sales_monthly_trends AS
WITH returns_by_item AS (
    SELECT
        order_item_id,
        SUM(return_quantity) AS returned_qty,
        SUM(refund_amount)   AS refund_amount
    FROM dw.fact_returns
    GROUP BY order_item_id
)
SELECT
    d.year_number,
    d.month_number,
    d.year_month,
    d.quarter_name,
    COUNT(DISTINCT CASE WHEN NOT f.is_cancelled THEN f.order_id END)                AS total_orders,
    COUNT(DISTINCT CASE WHEN f.is_cancelled THEN f.order_id END)                    AS cancelled_orders,
    SUM(CASE WHEN NOT f.is_cancelled THEN f.quantity ELSE 0 END)                    AS units_sold,
    ROUND(SUM(CASE WHEN NOT f.is_cancelled THEN f.gross_amount ELSE 0 END), 2)      AS gross_revenue,
    ROUND(SUM(CASE WHEN NOT f.is_cancelled THEN f.discount_amount ELSE 0 END), 2)   AS total_discounts,
    ROUND(SUM(CASE WHEN NOT f.is_cancelled THEN f.net_amount ELSE 0 END), 2)        AS net_order_revenue,
    ROUND(SUM(COALESCE(r.refund_amount, 0)), 2)                                     AS total_refunds,
    ROUND(
        SUM(CASE WHEN NOT f.is_cancelled THEN f.net_amount ELSE 0 END)
        - SUM(COALESCE(r.refund_amount, 0)),
        2
    )                                                                               AS net_revenue_after_returns,
    ROUND(SUM(CASE WHEN NOT f.is_cancelled THEN f.gross_margin_amount ELSE 0 END), 2) AS gross_margin,
    ROUND(
        SUM(CASE WHEN NOT f.is_cancelled THEN f.net_amount ELSE 0 END)
        / NULLIF(COUNT(DISTINCT CASE WHEN NOT f.is_cancelled THEN f.order_id END), 0),
        2
    )                                                                               AS average_order_value
FROM dw.fact_sales f
JOIN dw.dim_date d ON f.date_key = d.date_key
LEFT JOIN returns_by_item r ON f.order_item_id = r.order_item_id
GROUP BY d.year_number, d.month_number, d.year_month, d.quarter_name
ORDER BY d.year_month;

CREATE OR REPLACE VIEW marts.vw_sales_product_performance AS
WITH returns_by_item AS (
    SELECT
        order_item_id,
        SUM(return_quantity) AS returned_qty,
        SUM(refund_amount)   AS refund_amount
    FROM dw.fact_returns
    GROUP BY order_item_id
)
SELECT
    p.product_id,
    p.product_name,
    p.category,
    p.brand,
    SUM(CASE WHEN NOT f.is_cancelled THEN f.quantity ELSE 0 END)                  AS units_sold,
    SUM(COALESCE(r.returned_qty, 0))                                              AS units_returned,
    ROUND(SUM(CASE WHEN NOT f.is_cancelled THEN f.net_amount ELSE 0 END), 2)      AS net_order_revenue,
    ROUND(SUM(COALESCE(r.refund_amount, 0)), 2)                                   AS total_refunds,
    ROUND(SUM(CASE WHEN NOT f.is_cancelled THEN f.gross_margin_amount ELSE 0 END), 2) AS gross_margin,
    ROUND(
        SUM(COALESCE(r.returned_qty, 0))::NUMERIC * 100
        / NULLIF(SUM(CASE WHEN NOT f.is_cancelled THEN f.quantity ELSE 0 END), 0),
        2
    )                                                                             AS return_rate_pct
FROM dw.fact_sales f
JOIN dw.dim_product p ON f.product_key = p.product_key
LEFT JOIN returns_by_item r ON f.order_item_id = r.order_item_id
GROUP BY p.product_id, p.product_name, p.category, p.brand;

CREATE OR REPLACE VIEW marts.vw_sales_category_performance AS
SELECT
    category,
    SUM(units_sold)                      AS units_sold,
    SUM(units_returned)                  AS units_returned,
    ROUND(SUM(net_order_revenue), 2)     AS net_order_revenue,
    ROUND(SUM(total_refunds), 2)         AS total_refunds,
    ROUND(SUM(gross_margin), 2)          AS gross_margin,
    ROUND(
        SUM(gross_margin) * 100 / NULLIF(SUM(net_order_revenue), 0),
        2
    )                                    AS margin_pct
FROM marts.vw_sales_product_performance
GROUP BY category
ORDER BY net_order_revenue DESC;

CREATE OR REPLACE VIEW marts.vw_sales_store_performance AS
SELECT
    s.store_id,
    s.store_name,
    s.city,
    s.state,
    s.store_type,
    COUNT(DISTINCT CASE WHEN NOT f.is_cancelled THEN f.order_id END)                AS total_orders,
    SUM(CASE WHEN NOT f.is_cancelled THEN f.quantity ELSE 0 END)                    AS units_sold,
    ROUND(SUM(CASE WHEN NOT f.is_cancelled THEN f.net_amount ELSE 0 END), 2)        AS net_order_revenue,
    ROUND(SUM(CASE WHEN NOT f.is_cancelled THEN f.gross_margin_amount ELSE 0 END), 2) AS gross_margin,
    ROUND(
        SUM(CASE WHEN NOT f.is_cancelled THEN f.net_amount ELSE 0 END)
        / NULLIF(COUNT(DISTINCT CASE WHEN NOT f.is_cancelled THEN f.order_id END), 0),
        2
    )                                                                               AS average_order_value
FROM dw.fact_sales f
JOIN dw.dim_store s ON f.store_key = s.store_key
GROUP BY s.store_id, s.store_name, s.city, s.state, s.store_type
ORDER BY net_order_revenue DESC;

CREATE OR REPLACE VIEW marts.vw_sales_customer_performance AS
SELECT
    c.customer_id,
    c.customer_name,
    c.loyalty_tier,
    c.city      AS current_city,
    c.state     AS current_state,
    COUNT(DISTINCT CASE WHEN NOT f.is_cancelled THEN f.order_id END)                AS total_orders,
    SUM(CASE WHEN NOT f.is_cancelled THEN f.quantity ELSE 0 END)                    AS units_purchased,
    ROUND(SUM(CASE WHEN NOT f.is_cancelled THEN f.net_amount ELSE 0 END), 2)        AS lifetime_net_revenue,
    ROUND(
        SUM(CASE WHEN NOT f.is_cancelled THEN f.net_amount ELSE 0 END)
        / NULLIF(COUNT(DISTINCT CASE WHEN NOT f.is_cancelled THEN f.order_id END), 0),
        2
    )                                                                               AS average_order_value
FROM dw.fact_sales f
JOIN dw.dim_customer c_hist ON f.customer_key = c_hist.customer_key
JOIN dw.dim_customer c      ON c_hist.customer_id = c.customer_id AND c.is_current = TRUE
GROUP BY c.customer_id, c.customer_name, c.loyalty_tier, c.city, c.state
ORDER BY lifetime_net_revenue DESC;

CREATE OR REPLACE VIEW marts.vw_sales_channel_comparison AS
SELECT
    ch.channel_name,
    ch.channel_group,
    COUNT(DISTINCT CASE WHEN NOT f.is_cancelled THEN f.order_id END)                AS total_orders,
    SUM(CASE WHEN NOT f.is_cancelled THEN f.quantity ELSE 0 END)                    AS units_sold,
    ROUND(SUM(CASE WHEN NOT f.is_cancelled THEN f.net_amount ELSE 0 END), 2)        AS net_order_revenue,
    ROUND(
        SUM(CASE WHEN NOT f.is_cancelled THEN f.net_amount ELSE 0 END)
        / NULLIF(COUNT(DISTINCT CASE WHEN NOT f.is_cancelled THEN f.order_id END), 0),
        2
    )                                                                               AS average_order_value
FROM dw.fact_sales f
JOIN dw.dim_channel ch ON f.channel_key = ch.channel_key
GROUP BY ch.channel_name, ch.channel_group
ORDER BY net_order_revenue DESC;
