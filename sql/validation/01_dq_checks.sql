-- =============================================================================
-- FreshMart Enterprise Retail Data Warehouse
-- Phase 4: Staging Data Quality Framework (PostgreSQL)
-- =============================================================================

CREATE TABLE IF NOT EXISTS dq.dq_check_results (
    check_id            BIGSERIAL PRIMARY KEY,
    batch_id            VARCHAR(64) NOT NULL,
    table_name          VARCHAR(64) NOT NULL,
    check_name          VARCHAR(150) NOT NULL,
    check_type          VARCHAR(40) NOT NULL,
    severity            VARCHAR(15) NOT NULL,
    total_records       INTEGER NOT NULL,
    failed_records      INTEGER NOT NULL,
    pass_rate_pct       NUMERIC(6, 2) NOT NULL,
    status              VARCHAR(15) NOT NULL,
    details             TEXT,
    checked_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dq.rejected_records (
    rejection_id        BIGSERIAL PRIMARY KEY,
    batch_id            VARCHAR(64) NOT NULL,
    table_name          VARCHAR(64) NOT NULL,
    business_key        VARCHAR(100),
    rejection_reason    TEXT NOT NULL,
    record_payload      TEXT NOT NULL,
    rejected_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- SQL-based DQ Validation Views (live audit across staging)
CREATE OR REPLACE VIEW dq.vw_staging_row_counts AS
SELECT 'stg_customers'           AS table_name, COUNT(*) AS row_count FROM staging.stg_customers
UNION ALL SELECT 'stg_customer_updates',    COUNT(*) FROM staging.stg_customer_updates
UNION ALL SELECT 'stg_products',            COUNT(*) FROM staging.stg_products
UNION ALL SELECT 'stg_stores',              COUNT(*) FROM staging.stg_stores
UNION ALL SELECT 'stg_orders',              COUNT(*) FROM staging.stg_orders
UNION ALL SELECT 'stg_order_items',         COUNT(*) FROM staging.stg_order_items
UNION ALL SELECT 'stg_payments',            COUNT(*) FROM staging.stg_payments
UNION ALL SELECT 'stg_returns',             COUNT(*) FROM staging.stg_returns
UNION ALL SELECT 'stg_inventory_snapshots', COUNT(*) FROM staging.stg_inventory_snapshots
UNION ALL SELECT 'stg_web_events',          COUNT(*) FROM staging.stg_web_events;

CREATE OR REPLACE VIEW dq.vw_payment_reconciliation AS
WITH order_net AS (
    SELECT
        order_id,
        ROUND(SUM(quantity * unit_price - discount_amount), 2) AS expected_order_total
    FROM staging.stg_order_items
    GROUP BY order_id
)
SELECT
    p.payment_id,
    p.order_id,
    p.payment_amount,
    COALESCE(o.expected_order_total, 0) AS expected_order_total,
    ROUND(p.payment_amount - COALESCE(o.expected_order_total, 0), 2) AS diff_amount
FROM staging.stg_payments p
LEFT JOIN order_net o ON p.order_id = o.order_id
WHERE ABS(p.payment_amount - COALESCE(o.expected_order_total, 0)) > 0.05;

CREATE OR REPLACE VIEW dq.vw_referential_integrity_summary AS
SELECT 'orders.customer_id -> customers' AS relationship,
       COUNT(*) AS orphan_count
FROM staging.stg_orders o
LEFT JOIN staging.stg_customers c ON o.customer_id = c.customer_id
WHERE c.customer_id IS NULL
UNION ALL
SELECT 'orders.store_id -> stores', COUNT(*)
FROM staging.stg_orders o
LEFT JOIN staging.stg_stores s ON o.store_id = s.store_id
WHERE s.store_id IS NULL
UNION ALL
SELECT 'order_items.order_id -> orders', COUNT(*)
FROM staging.stg_order_items oi
LEFT JOIN staging.stg_orders o ON oi.order_id = o.order_id
WHERE o.order_id IS NULL
UNION ALL
SELECT 'order_items.product_id -> products', COUNT(*)
FROM staging.stg_order_items oi
LEFT JOIN staging.stg_products p ON oi.product_id = p.product_id
WHERE p.product_id IS NULL
UNION ALL
SELECT 'payments.order_id -> orders', COUNT(*)
FROM staging.stg_payments p
LEFT JOIN staging.stg_orders o ON p.order_id = o.order_id
WHERE o.order_id IS NULL
UNION ALL
SELECT 'returns.order_item_id -> order_items', COUNT(*)
FROM staging.stg_returns r
LEFT JOIN staging.stg_order_items oi ON r.order_item_id = oi.order_item_id
WHERE oi.order_item_id IS NULL;
