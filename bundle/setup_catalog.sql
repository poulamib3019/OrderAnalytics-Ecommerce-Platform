-- Unity Catalog Setup Script for Order Analytics Project
-- Run this script before deploying the Databricks Asset Bundle

-- ============================================================
-- 1. CREATE CATALOG
-- ============================================================
CREATE CATALOG IF NOT EXISTS order_catalog
COMMENT 'E-commerce order analytics catalog for Bronze-Silver-Gold architecture';

-- ============================================================
-- 2. CREATE SCHEMAS
-- ============================================================

-- Bronze Schema - Raw data from Kafka
CREATE SCHEMA IF NOT EXISTS order_catalog.bronze
COMMENT 'Bronze layer: Raw data ingested from Kafka topics';

-- Silver Schema - Cleaned and transformed dimensional model
CREATE SCHEMA IF NOT EXISTS order_catalog.silver
COMMENT 'Silver layer: Cleaned dimensional model with fact and dimension tables';

-- Gold Schema - Business KPI aggregations
CREATE SCHEMA IF NOT EXISTS order_catalog.gold
COMMENT 'Gold layer: Business KPI aggregations and metrics';

-- ============================================================
-- 3. GRANT PERMISSIONS (Update with your user/group)
-- ============================================================

-- Grant usage on catalog
GRANT USAGE ON CATALOG order_catalog TO `bala.poulami@gmail.com`;
GRANT CREATE ON CATALOG order_catalog TO `bala.poulami@gmail.com`;

-- Grant usage on schemas
GRANT USAGE ON SCHEMA order_catalog.bronze TO `bala.poulami@gmail.com`;
GRANT USAGE ON SCHEMA order_catalog.silver TO `bala.poulami@gmail.com`;
GRANT USAGE ON SCHEMA order_catalog.gold TO `bala.poulami@gmail.com`;

-- Grant table creation permissions
GRANT CREATE TABLE ON SCHEMA order_catalog.bronze TO `bala.poulami@gmail.com`;
GRANT CREATE TABLE ON SCHEMA order_catalog.silver TO `bala.poulami@gmail.com`;
GRANT CREATE TABLE ON SCHEMA order_catalog.gold TO `bala.poulami@gmail.com`;

-- ============================================================
-- 4. SET DEFAULT SCHEMA (Optional)
-- ============================================================
USE CATALOG order_catalog;

-- ============================================================
-- 5. VERIFY SETUP
-- ============================================================
-- Show catalogs
SHOW CATALOGS LIKE 'order_catalog';

-- Show schemas
SHOW SCHEMAS IN order_catalog;

-- Show grants on catalog
SHOW GRANTS ON CATALOG order_catalog;

-- ============================================================
-- CLEANUP SCRIPT (Run this to drop everything - USE WITH CAUTION!)
-- ============================================================
/*
-- Drop all tables in gold
DROP TABLE IF EXISTS order_catalog.gold.active_orders_per_region;
DROP TABLE IF EXISTS order_catalog.gold.order_volume_drop_per_category;

-- Drop all tables in silver
DROP TABLE IF EXISTS order_catalog.silver.customer_dim;
DROP TABLE IF EXISTS order_catalog.silver.product_dim;
DROP TABLE IF EXISTS order_catalog.silver.order_fact;

-- Drop all tables in bronze
DROP TABLE IF EXISTS order_catalog.bronze.orders_raw;
DROP TABLE IF EXISTS order_catalog.bronze.customers_raw;
DROP TABLE IF EXISTS order_catalog.bronze.products_raw;

-- Drop schemas
DROP SCHEMA IF EXISTS order_catalog.gold CASCADE;
DROP SCHEMA IF EXISTS order_catalog.silver CASCADE;
DROP SCHEMA IF EXISTS order_catalog.bronze CASCADE;

-- Drop catalog
DROP CATALOG IF EXISTS order_catalog CASCADE;
*/
