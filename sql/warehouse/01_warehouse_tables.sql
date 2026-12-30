-- =============================================================================
-- FreshMart Enterprise Retail Data Warehouse
-- Phase 5: Enterprise Star Schema DDL (PostgreSQL 18)
-- =============================================================================
-- Conformed Dimensions (6):
--   dim_date, dim_customer (SCD Type 1 + Type 2), dim_product,
--   dim_store, dim_channel, dim_payment_method
-- Fact Tables (4):
--   fact_sales       (grain: one row per order_item_id)
--   fact_inventory   (grain: one row per snapshot_date x store x product)
--   fact_payments    (grain: one row per payment_id / order)
--   fact_returns     (grain: one row per return_id / returned order item)
-- Operational ETL Control Tables (2):
--   etl_watermarks, etl_run_log
-- =============================================================================

-- ---------------------------------------------------------------------------
-- ETL Control Tables
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.etl_watermarks (
    pipeline_name       VARCHAR(100) PRIMARY KEY,
    last_watermark_ts   TIMESTAMP,
    last_batch_id       VARCHAR(64),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dw.etl_run_log (
    run_id              BIGSERIAL PRIMARY KEY,
    batch_id            VARCHAR(64) NOT NULL,
    pipeline_step       VARCHAR(100) NOT NULL,
    load_type           VARCHAR(20) NOT NULL,    -- FULL | INCREMENTAL
    rows_extracted      INTEGER NOT NULL DEFAULT 0,
    rows_inserted       INTEGER NOT NULL DEFAULT 0,
    rows_updated        INTEGER NOT NULL DEFAULT 0,
    rows_skipped        INTEGER NOT NULL DEFAULT 0,
    status              VARCHAR(20) NOT NULL,
    message             TEXT,
    started_at          TIMESTAMPTZ NOT NULL,
    finished_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ---------------------------------------------------------------------------
-- Dimension 1: dim_date (Smart surrogate key YYYYMMDD)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key            INTEGER PRIMARY KEY,     -- e.g. 20250131
    full_date           DATE NOT NULL UNIQUE,
    day_of_week         SMALLINT NOT NULL,       -- 1=Mon .. 7=Sun
    day_name            VARCHAR(15) NOT NULL,
    day_of_month        SMALLINT NOT NULL,
    day_of_year         SMALLINT NOT NULL,
    week_of_year        SMALLINT NOT NULL,
    month_number        SMALLINT NOT NULL,
    month_name          VARCHAR(15) NOT NULL,
    month_short         CHAR(3) NOT NULL,
    year_month          CHAR(7) NOT NULL,        -- YYYY-MM
    quarter_number      SMALLINT NOT NULL,
    quarter_name        CHAR(2) NOT NULL,        -- Q1..Q4
    year_number         SMALLINT NOT NULL,
    is_weekend          BOOLEAN NOT NULL,
    is_month_end        BOOLEAN NOT NULL
);

-- ---------------------------------------------------------------------------
-- Dimension 2: dim_customer (Hybrid SCD Type 1 + Type 2)
--   SCD Type 1 (overwrite in place): email, phone, loyalty_tier
--   SCD Type 2 (new version row):    city, state
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.dim_customer (
    customer_key            BIGSERIAL PRIMARY KEY,
    customer_id             VARCHAR(20) NOT NULL,     -- business key
    customer_name           VARCHAR(150) NOT NULL,
    email                   VARCHAR(255),             -- SCD Type 1
    phone                   VARCHAR(20),              -- SCD Type 1
    date_of_birth           DATE,
    gender                  VARCHAR(20),
    city                    VARCHAR(100) NOT NULL,    -- SCD Type 2
    state                   VARCHAR(100) NOT NULL,    -- SCD Type 2
    signup_date             DATE,
    loyalty_tier            VARCHAR(30),              -- SCD Type 1
    dq_flag_underage_signup BOOLEAN NOT NULL DEFAULT FALSE,
    effective_from          TIMESTAMP NOT NULL,
    effective_to            TIMESTAMP NOT NULL DEFAULT '9999-12-31 23:59:59',
    is_current              BOOLEAN NOT NULL DEFAULT TRUE,
    record_hash             VARCHAR(64) NOT NULL,
    change_source           VARCHAR(64)
);

CREATE INDEX IF NOT EXISTS idx_dim_cust_bk_current ON dw.dim_customer (customer_id, is_current);
CREATE UNIQUE INDEX IF NOT EXISTS uq_dim_cust_one_current
    ON dw.dim_customer (customer_id) WHERE is_current = TRUE;

-- ---------------------------------------------------------------------------
-- Dimension 3: dim_product (SCD Type 1)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.dim_product (
    product_key         BIGSERIAL PRIMARY KEY,
    product_id          VARCHAR(20) NOT NULL UNIQUE,
    product_name        VARCHAR(200) NOT NULL,
    category            VARCHAR(100) NOT NULL,
    brand               VARCHAR(100) NOT NULL,
    unit_price          NUMERIC(12, 2) NOT NULL,
    cost_price          NUMERIC(12, 2) NOT NULL,
    reorder_level       INTEGER NOT NULL,
    is_active           BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ---------------------------------------------------------------------------
-- Dimension 4: dim_store (SCD Type 1)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.dim_store (
    store_key           BIGSERIAL PRIMARY KEY,
    store_id            VARCHAR(20) NOT NULL UNIQUE,
    store_name          VARCHAR(150) NOT NULL,
    city                VARCHAR(100) NOT NULL,
    state               VARCHAR(100) NOT NULL,
    store_type          VARCHAR(50) NOT NULL,
    opened_date         DATE,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ---------------------------------------------------------------------------
-- Dimension 5: dim_channel
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.dim_channel (
    channel_key         BIGSERIAL PRIMARY KEY,
    channel_name        VARCHAR(30) NOT NULL UNIQUE,
    channel_group       VARCHAR(30) NOT NULL
);

-- ---------------------------------------------------------------------------
-- Dimension 6: dim_payment_method
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.dim_payment_method (
    payment_method_key  BIGSERIAL PRIMARY KEY,
    payment_method_name VARCHAR(50) NOT NULL UNIQUE,
    is_digital          BOOLEAN NOT NULL
);

-- ---------------------------------------------------------------------------
-- Fact 1: fact_sales (Grain: 1 row per order_item_id)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.fact_sales (
    sales_key               BIGSERIAL PRIMARY KEY,
    order_item_id           VARCHAR(20) NOT NULL UNIQUE,  -- degenerate grain key
    order_id                VARCHAR(20) NOT NULL,         -- degenerate dimension
    date_key                INTEGER NOT NULL REFERENCES dw.dim_date(date_key),
    customer_key            BIGINT  NOT NULL REFERENCES dw.dim_customer(customer_key),
    product_key             BIGINT  NOT NULL REFERENCES dw.dim_product(product_key),
    store_key               BIGINT  NOT NULL REFERENCES dw.dim_store(store_key),
    channel_key             BIGINT  NOT NULL REFERENCES dw.dim_channel(channel_key),
    order_timestamp         TIMESTAMP NOT NULL,
    order_status            VARCHAR(30) NOT NULL,
    quantity                INTEGER NOT NULL,
    unit_price              NUMERIC(12, 2) NOT NULL,
    unit_cost               NUMERIC(12, 2) NOT NULL,
    discount_amount         NUMERIC(12, 2) NOT NULL,
    gross_amount            NUMERIC(14, 2) NOT NULL,
    net_amount              NUMERIC(14, 2) NOT NULL,
    cost_amount             NUMERIC(14, 2) NOT NULL,
    gross_margin_amount     NUMERIC(14, 2) NOT NULL,
    is_cancelled            BOOLEAN NOT NULL DEFAULT FALSE,
    is_returned_order       BOOLEAN NOT NULL DEFAULT FALSE,
    dq_flag_before_signup   BOOLEAN NOT NULL DEFAULT FALSE,
    batch_id                VARCHAR(64) NOT NULL,
    loaded_at               TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_fact_sales_date     ON dw.fact_sales (date_key);
CREATE INDEX IF NOT EXISTS idx_fact_sales_customer ON dw.fact_sales (customer_key);
CREATE INDEX IF NOT EXISTS idx_fact_sales_product  ON dw.fact_sales (product_key);
CREATE INDEX IF NOT EXISTS idx_fact_sales_store    ON dw.fact_sales (store_key);
CREATE INDEX IF NOT EXISTS idx_fact_sales_order    ON dw.fact_sales (order_id);

-- ---------------------------------------------------------------------------
-- Fact 2: fact_inventory (Grain: 1 row per snapshot_date x store x product)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.fact_inventory (
    inventory_key           BIGSERIAL PRIMARY KEY,
    inventory_snapshot_id   VARCHAR(30) NOT NULL UNIQUE,
    date_key                INTEGER NOT NULL REFERENCES dw.dim_date(date_key),
    store_key               BIGINT  NOT NULL REFERENCES dw.dim_store(store_key),
    product_key             BIGINT  NOT NULL REFERENCES dw.dim_product(product_key),
    quantity_on_hand        INTEGER NOT NULL,
    reorder_level           INTEGER NOT NULL,
    stock_value_at_cost     NUMERIC(14, 2) NOT NULL,
    stock_value_at_retail   NUMERIC(14, 2) NOT NULL,
    is_low_stock            BOOLEAN NOT NULL,
    is_out_of_stock         BOOLEAN NOT NULL,
    batch_id                VARCHAR(64) NOT NULL,
    loaded_at               TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (date_key, store_key, product_key)
);

CREATE INDEX IF NOT EXISTS idx_fact_inv_date    ON dw.fact_inventory (date_key);
CREATE INDEX IF NOT EXISTS idx_fact_inv_store   ON dw.fact_inventory (store_key);
CREATE INDEX IF NOT EXISTS idx_fact_inv_product ON dw.fact_inventory (product_key);

-- ---------------------------------------------------------------------------
-- Fact 3: fact_payments (Grain: 1 row per payment_id)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.fact_payments (
    payment_key             BIGSERIAL PRIMARY KEY,
    payment_id              VARCHAR(20) NOT NULL UNIQUE,
    order_id                VARCHAR(20) NOT NULL,
    date_key                INTEGER NOT NULL REFERENCES dw.dim_date(date_key),
    customer_key            BIGINT  NOT NULL REFERENCES dw.dim_customer(customer_key),
    store_key               BIGINT  NOT NULL REFERENCES dw.dim_store(store_key),
    payment_method_key      BIGINT  NOT NULL REFERENCES dw.dim_payment_method(payment_method_key),
    payment_timestamp       TIMESTAMP NOT NULL,
    payment_status          VARCHAR(30) NOT NULL,
    payment_amount          NUMERIC(14, 2) NOT NULL,
    batch_id                VARCHAR(64) NOT NULL,
    loaded_at               TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_fact_pay_date  ON dw.fact_payments (date_key);
CREATE INDEX IF NOT EXISTS idx_fact_pay_order ON dw.fact_payments (order_id);

-- ---------------------------------------------------------------------------
-- Fact 4: fact_returns (Grain: 1 row per return_id)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.fact_returns (
    return_key              BIGSERIAL PRIMARY KEY,
    return_id               VARCHAR(20) NOT NULL UNIQUE,
    order_id                VARCHAR(20) NOT NULL,
    order_item_id           VARCHAR(20) NOT NULL,
    date_key                INTEGER NOT NULL REFERENCES dw.dim_date(date_key),
    customer_key            BIGINT  NOT NULL REFERENCES dw.dim_customer(customer_key),
    product_key             BIGINT  NOT NULL REFERENCES dw.dim_product(product_key),
    store_key               BIGINT  NOT NULL REFERENCES dw.dim_store(store_key),
    return_quantity         INTEGER NOT NULL,
    refund_amount           NUMERIC(14, 2) NOT NULL,
    return_reason           VARCHAR(100) NOT NULL,
    return_status           VARCHAR(30) NOT NULL,
    batch_id                VARCHAR(64) NOT NULL,
    loaded_at               TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_fact_ret_date    ON dw.fact_returns (date_key);
CREATE INDEX IF NOT EXISTS idx_fact_ret_order   ON dw.fact_returns (order_id);
CREATE INDEX IF NOT EXISTS idx_fact_ret_product ON dw.fact_returns (product_key);
