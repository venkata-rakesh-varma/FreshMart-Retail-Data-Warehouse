-- =============================================================================
-- FreshMart Enterprise Retail Data Warehouse
-- Phase 8: Key Analytical & Reconciliation SQL Queries (PostgreSQL)
-- =============================================================================

-- Q1. Executive KPI Snapshot (No Double Counting)
WITH sales_agg AS (
    SELECT
        COUNT(DISTINCT CASE WHEN NOT is_cancelled THEN order_id END) AS completed_orders,
        COUNT(DISTINCT CASE WHEN is_cancelled THEN order_id END)     AS cancelled_orders,
        SUM(CASE WHEN NOT is_cancelled THEN quantity ELSE 0 END)     AS units_sold,
        ROUND(SUM(CASE WHEN NOT is_cancelled THEN gross_amount ELSE 0 END), 2) AS gross_revenue,
        ROUND(SUM(CASE WHEN NOT is_cancelled THEN discount_amount ELSE 0 END), 2) AS total_discounts,
        ROUND(SUM(CASE WHEN NOT is_cancelled THEN net_amount ELSE 0 END), 2) AS net_order_revenue,
        ROUND(SUM(CASE WHEN NOT is_cancelled THEN gross_margin_amount ELSE 0 END), 2) AS gross_margin
    FROM dw.fact_sales
),
ret_agg AS (
    SELECT ROUND(SUM(refund_amount), 2) AS total_refunds FROM dw.fact_returns
)
SELECT
    s.completed_orders,
    s.cancelled_orders,
    s.units_sold,
    s.gross_revenue,
    s.total_discounts,
    s.net_order_revenue,
    r.total_refunds,
    ROUND(s.net_order_revenue - r.total_refunds, 2) AS net_revenue_after_returns,
    s.gross_margin,
    ROUND(s.net_order_revenue / NULLIF(s.completed_orders, 0), 2) AS avg_order_value
FROM sales_agg s
CROSS JOIN ret_agg r;

-- Q2. Online vs. In-Store Sales Trend by Year
SELECT
    d.year_number,
    ch.channel_name,
    COUNT(DISTINCT CASE WHEN NOT f.is_cancelled THEN f.order_id END) AS orders,
    ROUND(SUM(CASE WHEN NOT f.is_cancelled THEN f.net_amount ELSE 0 END), 2) AS net_revenue
FROM dw.fact_sales f
JOIN dw.dim_date d     ON f.date_key = d.date_key
JOIN dw.dim_channel ch ON f.channel_key = ch.channel_key
GROUP BY d.year_number, ch.channel_name
ORDER BY d.year_number, ch.channel_name;

-- Q3. Top 10 Products by Net Revenue & Margin
SELECT
    product_id, product_name, category, units_sold, net_order_revenue, gross_margin, return_rate_pct
FROM marts.vw_sales_product_performance
ORDER BY net_order_revenue DESC
LIMIT 10;

-- Q4. Payment Method Distribution (Paid vs Failed vs Refunded)
SELECT
    pm.payment_method_name,
    p.payment_status,
    COUNT(*) AS payment_count,
    ROUND(SUM(p.payment_amount), 2) AS total_amount
FROM dw.fact_payments p
JOIN dw.dim_payment_method pm ON p.payment_method_key = pm.payment_method_key
GROUP BY pm.payment_method_name, p.payment_status
ORDER BY pm.payment_method_name, p.payment_status;

-- Q5. SCD Type 2 Audit: Customers with Historical City Changes
SELECT
    customer_id,
    city,
    state,
    loyalty_tier,
    effective_from,
    effective_to,
    is_current,
    change_source
FROM dw.dim_customer
WHERE customer_id IN (
    SELECT customer_id
    FROM dw.dim_customer
    GROUP BY customer_id
    HAVING COUNT(*) > 1
)
ORDER BY customer_id, effective_from
LIMIT 20;

-- Q6. Full Reconciliation: Staging Order Items vs DW fact_sales vs DW fact_payments
SELECT
    'stg_order_items' AS source_layer,
    COUNT(*) AS row_count,
    ROUND(SUM(net_line_amount), 2) AS total_amount
FROM staging.stg_order_items
UNION ALL
SELECT
    'dw.fact_sales',
    COUNT(*),
    ROUND(SUM(net_amount), 2)
FROM dw.fact_sales
UNION ALL
SELECT
    'dw.fact_payments',
    COUNT(*),
    ROUND(SUM(payment_amount), 2)
FROM dw.fact_payments;

-- Q7. Top 10 Highest-Risk Out-of-Stock Store-Product Alerts (Latest Month)
SELECT *
FROM marts.vw_inventory_low_stock_alerts
LIMIT 10;
