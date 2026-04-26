# Order Analytics E-commerce Platform - Databricks Asset Bundle

## Overview

This Databricks Asset Bundle (DAB) implements a complete real-time analytics pipeline for e-commerce order data using Spark Declarative Pipelines with a Kafka -> Bronze -> Silver -> Gold architecture.

## Architecture

```
Kafka Topics (orders, customers, products)
    ↓
Bronze Layer (Streaming Tables)
    - order_catalog.bronze.orders_raw
    - order_catalog.bronze.customers_raw
    - order_catalog.bronze.products_raw
    ↓
Silver Layer (Streaming Tables - Dimensional Model)
    - order_catalog.silver.customer_dim
    - order_catalog.silver.product_dim
    - order_catalog.silver.order_fact
    ↓
Gold Layer (Materialized Views - KPIs)
    - order_catalog.gold.active_orders_per_region
    - order_catalog.gold.order_volume_drop_per_category
```

## Prerequisites

1. **Databricks CLI** (version 0.205.0 or above)
   ```bash
   # Install on Windows
   winget install Databricks.DatabricksCLI
   
   # Verify installation
   databricks -v
   ```

2. **Unity Catalog Setup**
   - Create catalog: `order_catalog`
   - Create schemas: `bronze`, `silver`, `gold`
   ```sql
   CREATE CATALOG IF NOT EXISTS order_catalog;
   CREATE SCHEMA IF NOT EXISTS order_catalog.bronze;
   CREATE SCHEMA IF NOT EXISTS order_catalog.silver;
   CREATE SCHEMA IF NOT EXISTS order_catalog.gold;
   ```

3. **Kafka Setup**
   - Running Kafka cluster with topics:
     - `order-status-topic`
     - `customer-topic`
     - `product-topic`
   - Update Kafka bootstrap servers in `databricks.yml` or use variable override

## Project Structure

```
OrderAnalytics-Ecommerce-Platform/
├── bundle/
│   ├── databricks.yml                          # Main bundle configuration
│   ├── README.md                               # This file
│   ├── resources/                              # Resource definitions
│   │   ├── order_analytics.pipeline.yml        # Pipeline configuration
│   │   └── order_analytics.job.yml             # Workflow job configuration
│   ├── sql/                                    # SQL validation scripts
│   │   ├── validate_metrics.sql
│   │   └── validate_coverage.sql
│   └── src/                                    # Source code (standard DABs structure)
│       ├── bronze/
│       │   └── kafka_consumer_bronze.py        # Kafka ingestion
│       ├── silver/
│       │   ├── data_cleaning_silver.py         # Data cleaning & transformation
│       │   └── dimensional_model.py            # Dimensional model orchestration
│       └── gold/
│           └── kpi_aggregations.py             # KPI calculations
├── config/
│   └── config.py                               # Configuration utilities
├── bronze/                                     # Source files (copied to bundle/src/)
├── silver/                                     # Source files (copied to bundle/src/)
└── gold/                                       # Source files (copied to bundle/src/)
```

## Bundle Resources

### 1. Pipeline: `order_analytics_pipeline`
- Processes data from bronze → silver → gold layers
- Uses Python files in `src/` directory
- Serverless compute with Photon enabled

### 2. Job: `order_analytics_workflow`
- Task 1: Runs the pipeline
- Task 2: Validates semantic views (runs after pipeline completes)
- Task 3: Validates regional coverage
- Scheduled daily at 2 AM Pacific

## Deployment

### 1. Authenticate with Databricks CLI

```bash
databricks configure --token
```

Enter:
- Databricks workspace URL: `https://dbc-bfec5903-9064.cloud.databricks.com`
- Personal access token: (generate from User Settings -> Access Tokens)

### 2. Navigate to Bundle Directory

```bash
cd /path/to/OrderAnalytics-Ecommerce-Platform/bundle
```

### 3. Validate Bundle Configuration

```bash
databricks bundle validate --strict
```

This checks for syntax errors and validates the configuration.

### 4. Deploy to Development Environment

```bash
# Deploy to dev (default target)
databricks bundle deploy

# Or explicitly specify target
databricks bundle deploy --target dev
```

### 5. Deploy to Staging/Production

```bash
# Deploy to staging
databricks bundle deploy --target staging

# Deploy to production
databricks bundle deploy --target prod
```

## Running the Workflow

### Option 1: Using Databricks CLI

```bash
# Run the complete workflow (pipeline + validations)
databricks bundle run order_analytics_workflow --target dev

# Run only the pipeline
databricks bundle run order_analytics_pipeline --target dev
```

### Option 2: Using Databricks UI

1. Navigate to **Workflows** > **Jobs**
2. Find your job: `Order Analytics Complete Workflow - dev`
3. Click **Run now** to start the workflow

### Option 3: Scheduled Execution

The workflow is scheduled to run automatically daily at 2 AM Pacific time. The schedule can be modified in `resources/order_analytics.job.yml`.

## Configuration Variables

Override default values during deployment:

```bash
# Override Kafka bootstrap servers
databricks bundle deploy --target dev --var kafka_bootstrap_servers="your-kafka-server:9092"

# Override catalog name
databricks bundle deploy --target dev --var catalog_name="custom_catalog"

# Override warehouse ID
databricks bundle deploy --target dev --var warehouse_id="your-warehouse-id"
```

## Monitoring and Troubleshooting

### View Pipeline Status

```bash
# List pipelines
databricks pipelines list

# Get pipeline details
databricks pipelines get <pipeline-id>
```

### View Job Run Status

```bash
# List job runs
databricks jobs list

# Get job run details
databricks jobs get-run <run-id>
```

### Check Pipeline Logs

1. Navigate to **Workflows** > **Lakeflow Pipelines**
2. Click on your pipeline
3. View **Event logs** and **Data quality metrics**

### Common Issues

**Issue:** Pipeline fails with "Catalog not found"
- **Solution:** Ensure `order_catalog` catalog exists and you have proper permissions

**Issue:** Kafka connection timeout
- **Solution:** 
  - Verify Kafka bootstrap servers
  - Check network connectivity
  - Update `kafka_bootstrap_servers` variable

**Issue:** Schema mismatch errors
- **Solution:** Review pipeline event logs for specific schema issues

**Issue:** Job fails at semantic view validation
- **Solution:** Ensure gold layer tables exist and warehouse_id is configured

## KPI Outputs

### 1. Active Orders per Region
Location: `order_catalog.gold.active_orders_per_region`

Metrics:
- `active_orders_count`: Count of active orders in last 6 months
- `total_active_order_value`: Total value of active orders
- Grouped by `region`

### 2. Order Volume Drop per Category
Location: `order_catalog.gold.order_volume_drop_per_category`

Metrics:
- `current_order_count`: Orders in last 3 months
- `previous_order_count`: Orders in 3-6 months ago period
- `order_count_drop`: Percentage change
- `quantity_drop_percentage`: Quantity-based percentage change
- Grouped by `product_category`

## Querying the Data

```sql
-- View active orders per region
SELECT * FROM order_catalog.gold.active_orders_per_region
ORDER BY active_orders_count DESC;

-- Analyze order volume drops
SELECT * FROM order_catalog.gold.order_volume_drop_per_category
WHERE order_count_drop < -10  -- Categories with >10% drop
ORDER BY order_count_drop ASC;

-- Explore silver layer fact table
SELECT 
  region,
  product_category,
  COUNT(*) as order_count,
  SUM(total_amount) as total_revenue
FROM order_catalog.silver.order_fact
WHERE is_active = true
GROUP BY region, product_category
ORDER BY total_revenue DESC;
```

## Development Workflow

1. **Make changes** to Python files in `src/` or resource configurations
2. **Validate** changes: `databricks bundle validate --strict`
3. **Deploy to dev**: `databricks bundle deploy --target dev`
4. **Test** in development environment
5. **Deploy to staging**: `databricks bundle deploy --target staging`
6. **Run integration tests** in staging
7. **Deploy to production**: `databricks bundle deploy --target prod`

## Clean Up

### Stop Pipeline

```bash
databricks pipelines stop <pipeline-id>
```

### Delete Bundle Resources (Development Only)

```bash
databricks bundle destroy --target dev
```

**Warning:** This will delete the pipeline and job but not the data tables. To delete tables:

```sql
DROP TABLE IF EXISTS order_catalog.bronze.orders_raw;
DROP TABLE IF EXISTS order_catalog.bronze.customers_raw;
DROP TABLE IF EXISTS order_catalog.bronze.products_raw;
DROP TABLE IF EXISTS order_catalog.silver.customer_dim;
DROP TABLE IF EXISTS order_catalog.silver.product_dim;
DROP TABLE IF EXISTS order_catalog.silver.order_fact;
DROP TABLE IF EXISTS order_catalog.gold.active_orders_per_region;
DROP TABLE IF EXISTS order_catalog.gold.order_volume_drop_per_category;
```

## Support

For issues or questions:
- Check pipeline event logs in Databricks UI
- Review Spark Declarative Pipeline documentation
- Contact: bala.poulami@gmail.com

## Version History

- **v1.0.0** - Initial release with Kafka -> Bronze -> Silver -> Gold pipeline
- **v1.1.0** - Migrated to DABs standard structure with `src/` directory
  - Added pipeline resource configuration
  - Added complete workflow job with pipeline task
  - Pipeline completion triggers semantic view validation
  - Unity Catalog integration
  - Spark Declarative Pipelines implementation
