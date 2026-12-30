-- =============================================================================
-- FreshMart Enterprise Retail Data Warehouse
-- Phase 3: PostgreSQL Staging Layer DDL (All 10 Source Datasets + Audit Log)
-- =============================================================================
-- Every staging table includes batch lineage columns:
--   batch_id, ingested_at, source_file
-- Identifiers (including phone) are stored as VARCHAR to prevent coercion.
-- =============================================================================

-- Batch ingestion audit table
CREATE TABLE IF NOT EXISTS staging.ingestion_log (
    log_id          BIGSERIAL PRIMARY KEY,
    batch_id        VARCHAR(64) NOT NULL,
    dataset_name    VARCHAR(64) NOT NULL,
    source_file     VARCHAR(255) NOT NULL,
    row_count       INTEGER NOT NULL,
    status          VARCHAR(20) NOT NULL,
    error_message   TEXT,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 1. Customers
CREATE TABLE IF NOT EXISTS staging.stg_customers (
    customer_id             VARCHAR(20),
    customer_name           VARCHAR(150),
    email                   VARCHAR(255),
    phone                   VARCHAR(20),
    date_of_birth           DATE,
    gender                  VARCHAR(20),
    city                    VARCHAR(100),
    state                   VARCHAR(100),
    signup_date             DATE,
    loyalty_tier            VARCHAR(30),
    dq_flag_underage_signup BOOLEAN DEFAULT FALSE,
    dq_warning_notes        TEXT,
    batch_id                VARCHAR(64) NOT NULL,
    source_file             VARCHAR(255) NOT NULL,
    ingested_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Customer Updates (SCD Type 2 change events)
CREATE TABLE IF NOT EXISTS staging.stg_customer_updates (
    update_id               VARCHAR(20),
    customer_id             VARCHAR(20),
    effective_timestamp     TIMESTAMP,
    attribute_name          VARCHAR(64),
    old_value               VARCHAR(255),
    new_value               VARCHAR(255),
    change_source           VARCHAR(64),
    dq_flag_before_signup   BOOLEAN DEFAULT FALSE,
    dq_warning_notes        TEXT,
    batch_id                VARCHAR(64) NOT NULL,
    source_file             VARCHAR(255) NOT NULL,
    ingested_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 3. Products
CREATE TABLE IF NOT EXISTS staging.stg_products (
    product_id              VARCHAR(20),
    product_name            VARCHAR(200),
    category                VARCHAR(100),
    brand                   VARCHAR(100),
    unit_price              NUMERIC(12, 2),
    cost_price              NUMERIC(12, 2),
    reorder_level           INTEGER,
    is_active               BOOLEAN,
    dq_flag_negative_margin BOOLEAN DEFAULT FALSE,
    dq_warning_notes        TEXT,
    batch_id                VARCHAR(64) NOT NULL,
    source_file             VARCHAR(255) NOT NULL,
    ingested_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 4. Stores
CREATE TABLE IF NOT EXISTS staging.stg_stores (
    store_id                VARCHAR(20),
    store_name              VARCHAR(150),
    city                    VARCHAR(100),
    state                   VARCHAR(100),
    store_type              VARCHAR(50),
    opened_date             DATE,
    batch_id                VARCHAR(64) NOT NULL,
    source_file             VARCHAR(255) NOT NULL,
    ingested_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 5. Orders
CREATE TABLE IF NOT EXISTS staging.stg_orders (
    order_id                VARCHAR(20),
    customer_id             VARCHAR(20),
    order_timestamp         TIMESTAMP,
    store_id                VARCHAR(20),
    channel                 VARCHAR(30),
    order_status            VARCHAR(30),
    dq_flag_before_signup   BOOLEAN DEFAULT FALSE,
    dq_warning_notes        TEXT,
    batch_id                VARCHAR(64) NOT NULL,
    source_file             VARCHAR(255) NOT NULL,
    ingested_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 6. Order Items
CREATE TABLE IF NOT EXISTS staging.stg_order_items (
    order_item_id           VARCHAR(20),
    order_id                VARCHAR(20),
    product_id              VARCHAR(20),
    quantity                INTEGER,
    unit_price              NUMERIC(12, 2),
    discount_amount         NUMERIC(12, 2),
    gross_line_amount       NUMERIC(14, 2),
    net_line_amount         NUMERIC(14, 2),
    batch_id                VARCHAR(64) NOT NULL,
    source_file             VARCHAR(255) NOT NULL,
    ingested_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 7. Payments
CREATE TABLE IF NOT EXISTS staging.stg_payments (
    payment_id              VARCHAR(20),
    order_id                VARCHAR(20),
    payment_timestamp       TIMESTAMP,
    payment_method          VARCHAR(50),
    payment_amount          NUMERIC(14, 2),
    payment_status          VARCHAR(30),
    batch_id                VARCHAR(64) NOT NULL,
    source_file             VARCHAR(255) NOT NULL,
    ingested_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 8. Returns
CREATE TABLE IF NOT EXISTS staging.stg_returns (
    return_id               VARCHAR(20),
    order_id                VARCHAR(20),
    order_item_id           VARCHAR(20),
    return_date             DATE,
    return_quantity         INTEGER,
    refund_amount           NUMERIC(14, 2),
    return_reason           VARCHAR(100),
    return_status           VARCHAR(30),
    batch_id                VARCHAR(64) NOT NULL,
    source_file             VARCHAR(255) NOT NULL,
    ingested_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 9. Inventory Snapshots
CREATE TABLE IF NOT EXISTS staging.stg_inventory_snapshots (
    inventory_snapshot_id   VARCHAR(30),
    snapshot_date           DATE,
    store_id                VARCHAR(20),
    product_id              VARCHAR(20),
    quantity_on_hand        INTEGER,
    reorder_level           INTEGER,
    batch_id                VARCHAR(64) NOT NULL,
    source_file             VARCHAR(255) NOT NULL,
    ingested_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 10. Web Events
CREATE TABLE IF NOT EXISTS staging.stg_web_events (
    event_id                VARCHAR(20),
    session_id              VARCHAR(30),
    customer_id             VARCHAR(20),   -- nullable (anonymous sessions)
    event_timestamp         TIMESTAMP,
    event_type              VARCHAR(50),
    product_id              VARCHAR(20),   -- nullable (non-product events)
    device_type             VARCHAR(30),
    source                  VARCHAR(50),
    batch_id                VARCHAR(64) NOT NULL,
    source_file             VARCHAR(255) NOT NULL,
    ingested_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Helpful staging lookup indexes
CREATE INDEX IF NOT EXISTS idx_stg_orders_batch      ON staging.stg_orders (batch_id);
CREATE INDEX IF NOT EXISTS idx_stg_orders_cust       ON staging.stg_orders (customer_id);
CREATE INDEX IF NOT EXISTS idx_stg_order_items_ord   ON staging.stg_order_items (order_id);
CREATE INDEX IF NOT EXISTS idx_stg_payments_ord      ON staging.stg_payments (order_id);
CREATE INDEX IF NOT EXISTS idx_stg_returns_oi        ON staging.stg_returns (order_item_id);
CREATE INDEX IF NOT EXISTS idx_stg_inv_snap_date     ON staging.stg_inventory_snapshots (snapshot_date);
CREATE INDEX IF NOT EXISTS idx_stg_cu_cust           ON staging.stg_customer_updates (customer_id);
