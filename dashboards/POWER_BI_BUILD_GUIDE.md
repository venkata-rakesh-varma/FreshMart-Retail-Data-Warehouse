# FreshMart Power BI Dashboard Build Guide (4 Pages)

Power BI Desktop is installed on your machine at:
`C:\ProgramData\Microsoft\Windows\Start Menu\Programs\Microsoft Power BI Desktop\Power BI Desktop.lnk`

## Step 1 — Load the Data Model
You have **two options**:
1. **Live PostgreSQL (recommended after creating `.env`):** Get Data → PostgreSQL database → `localhost:5432`, DB `freshmart_dw` → load all `dw.dim_*` and `dw.fact_*` tables.
2. **Immediate offline CSV import:** Get Data → Folder / Text-CSV → import all `dim_*.csv` and `fact_*.csv` from `E:\dwe\dashboards\data\`.

## Step 2 — Create Star Schema Relationships (Model View)
Set all relationships to **One-to-Many (1:*)**, **Single** cross-filter direction:
- `dim_date[date_key]` → `fact_sales[date_key]`
- `dim_date[date_key]` → `fact_inventory[date_key]`
- `dim_date[date_key]` → `fact_payments[date_key]`
- `dim_date[date_key]` → `fact_returns[date_key]`
- `dim_customer[customer_key]` → `fact_sales[customer_key]`
- `dim_product[product_key]` → `fact_sales[product_key]`, `fact_inventory[product_key]`, `fact_returns[product_key]`
- `dim_store[store_key]` → `fact_sales[store_key]`, `fact_inventory[store_key]`, `fact_payments[store_key]`, `fact_returns[store_key]`
- `dim_channel[channel_key]` → `fact_sales[channel_key]`
- `dim_payment_method[payment_method_key]` → `fact_payments[payment_method_key]`

Mark `dim_date` as the **Date Table** using `dim_date[full_date]`.

## Step 3 — Add DAX Measures
Copy every measure from [freshmart_dax_measures.dax](file:///e:/dwe/dashboards/freshmart_dax_measures.dax) into a dedicated `_Measures` table.

## Step 4 — Build the Four Dashboard Pages

### Page 1: Executive Overview
- **KPI Cards:** Net Order Revenue, Total Refunds, Net Revenue After Returns, Gross Margin %, Total Orders, AOV.
- **Visuals:**
  - Line + Clustered Column chart: Monthly Net Revenue & Orders (`dim_date[year_month]`).
  - Donut chart: Online vs. In-Store Revenue Share (`dim_channel[channel_name]`).
  - Bar chart: Revenue by Category (`dim_product[category]`).
  - Filled Map / Horizontal Bar: Revenue by State (`dim_store[state]`).
- **Slicers:** Year, Quarter, Channel, State.

### Page 2: Sales Analysis
- **KPI Cards:** Gross Revenue, Total Discounts, Units Sold, Cancelled Orders.
- **Visuals:**
  - Matrix (drill-down): Category → Brand → Product (`Net Order Revenue`, `Gross Margin %`, `Units Sold`, `Return Rate %`).
  - Ranked Bar Chart: Top 10 Stores by Net Revenue (`dim_store[store_name]`).
  - Stacked Bar Chart: Payment Method & Status (`dim_payment_method[payment_method_name]`, `fact_payments[payment_status]`).
  - Monthly YoY Trend Line (`Net Order Revenue` vs `Net Revenue YoY %`).

### Page 3: Customer Analysis
- **KPI Cards:** Active Customers (`DISTINCTCOUNT`), Repeat Customer %, Avg Lifetime Value, Historical City Movers (600 SCD Type 2 customers).
- **Visuals:**
  - Bar chart: Revenue & Customers by Loyalty Tier (`dim_customer[loyalty_tier]`).
  - Table: Top 20 Customers by Lifetime Net Revenue (`customer_id`, `customer_name`, `loyalty_tier`, `city`, `Net Order Revenue`).
  - Geographic Breakdown: Customers & Revenue by State / City.
  - SCD Type 2 Drill-through Table: Customers with `is_current` history (`customer_id`, `city`, `state`, `effective_from`, `effective_to`, `change_source`).

### Page 4: Inventory Analysis
- **KPI Cards:** Current Units On Hand, Current Stock Value (Cost), Current Low Stock SKUs, Current Out Of Stock SKUs.
- **Visuals:**
  - Line Chart: Monthly Total Stock On Hand & Low-Stock % (`mart_inventory_monthly_summary`).
  - Clustered Bar Chart: Low-Stock & Out-of-Stock SKUs by Store (`mart_inventory_latest_by_store`).
  - Scatter Plot: Product Demand (`Units Sold`) vs. `Current Units On Hand` (quadrant highlights stock-out risks!).
  - Action Table: Low-Stock Alert List (`mart_inventory_low_stock_alerts`) sorted by `is_out_of_stock` DESC, `shortage_units` DESC.

## Step 5 — Reconciliation Check
Verify Page 1 KPI card totals match [03_analytical_queries.sql](file:///e:/dwe/sql/marts/03_analytical_queries.sql) (`Q1` executive snapshot) exactly to the penny before publishing!
