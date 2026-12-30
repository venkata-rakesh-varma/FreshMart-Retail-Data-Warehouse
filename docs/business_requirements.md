# FreshMart Retail Group — Business Requirements Document (BRD)

## 1. Executive Summary
FreshMart Retail Group operates **20 retail stores** across 10 cities and 6 states in India and serves customers through both **In-Store** and **Online** channels. Operational data resides in 10 disconnected CSV extracts (`customers`, `customer_updates`, `products`, `stores`, `orders`, `order_items`, `payments`, `returns`, `inventory_snapshots`, `web_events`), preventing consistent cross-functional reporting.

## 2. Business Objectives
1. Consolidate all 10 source extracts into a single centralized, audited **Enterprise Retail Data Warehouse**.
2. Enforce automated data-quality checks without silently discarding invalid records.
3. Track historical customer relocation changes accurately using **SCD Type 2**.
4. Deliver reconciled KPIs across **Sales, Customers, Payments, Returns, and Inventory**.
5. Enable self-service executive dashboards in **Power BI Desktop**.

## 3. Key Business Questions Answered
- **Executive:** What are monthly gross revenue, discounts, net revenue, refunds, margin %, and AOV?
- **Sales:** How do Online vs. In-Store channels compare? Which categories, brands, products, and stores drive profit vs. returns?
- **Customers:** Who are our top lifetime-value buyers? How does loyalty tier correlate with spend? Where have customers moved over time?
- **Inventory:** Which store-SKU pairs are low-stock or out-of-stock right now? Which fast-moving products face stock-out risk?

## 4. Non-Functional Requirements
- Local-first open-source stack (Python, Pandas, PostgreSQL, SQLAlchemy, `psycopg`, `pytest`, Power BI Desktop).
- Zero hardcoded passwords (environment variables / `.env`).
- Idempotent, restartable batch ETL with complete audit lineage (`batch_id`, `ingested_at`, `source_file`).
- Immutable raw data layer (`data/raw/`).
