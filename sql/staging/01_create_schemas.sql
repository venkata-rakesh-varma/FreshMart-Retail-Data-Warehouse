-- =============================================================================
-- FreshMart Enterprise Retail Data Warehouse
-- Phase 3: Database Schemas
-- Run connected to database: freshmart_dw (CREATE DATABASE freshmart_dw;)
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS dq;
CREATE SCHEMA IF NOT EXISTS dw;
CREATE SCHEMA IF NOT EXISTS marts;

COMMENT ON SCHEMA staging IS 'Raw/standardized CSV landing layer with batch lineage metadata';
COMMENT ON SCHEMA dq      IS 'Data quality audit logs, rule results, and rejected records';
COMMENT ON SCHEMA dw      IS 'Enterprise Star Schema (conformed dimensions and fact tables)';
COMMENT ON SCHEMA marts   IS 'Business-facing Sales and Inventory analytical views and materialized views';
