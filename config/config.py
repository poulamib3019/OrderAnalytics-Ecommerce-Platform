"""
Configuration file for Order Analytics project
Contains all configuration parameters for Bronze, Silver, and Gold layers
Updated to use Unity Catalog tables for Silver and Gold layers
"""

# Kafka Configuration
KAFKA_CONFIG = {
    "bootstrap_servers": "localhost:9092",  # Update with your Kafka bootstrap servers
    "starting_offset": "latest",  # Options: latest, earliest, or specific offset
    "fail_on_data_loss": "false",
    "topics": {
        "orders": "order-status-topic",  # Order events topic
        "customers": "customer-topic",  # Customer dimension topic
        "products": "product-topic"  # Product dimension topic
    }
}

# Unity Catalog Configuration
CATALOG_NAME = "order_catalog"

# Delta Lake Paths (Bronze layer still uses paths, Silver/Gold use Unity Catalog)
DELTA_PATHS = {
    "bronze": {
        "orders": f"/mnt/delta/{CATALOG_NAME}/bronze/orders_raw",
        "customers": f"/mnt/delta/{CATALOG_NAME}/bronze/customers_raw",
        "products": f"/mnt/delta/{CATALOG_NAME}/bronze/products_raw",
        "checkpoints": {
            "orders": f"/mnt/delta/checkpoints/{CATALOG_NAME}/bronze/orders",
            "customers": f"/mnt/delta/checkpoints/{CATALOG_NAME}/bronze/customers",
            "products": f"/mnt/delta/checkpoints/{CATALOG_NAME}/bronze/products"
        }
    }
}

# Unity Catalog Table Names
TABLE_NAMES = {
    "bronze": {
        "orders": f"{CATALOG_NAME}.bronze.orders_raw",
        "customers": f"{CATALOG_NAME}.bronze.customers_raw",
        "products": f"{CATALOG_NAME}.bronze.products_raw"
    },
    "silver": {
        "order_fact": f"{CATALOG_NAME}.silver.order_fact",
        "customer_dim": f"{CATALOG_NAME}.silver.customer_dim",
        "product_dim": f"{CATALOG_NAME}.silver.product_dim"
    },
    "gold": {
        "active_orders_per_region": f"{CATALOG_NAME}.gold.active_orders_per_region",
        "order_volume_drop_per_category": f"{CATALOG_NAME}.gold.order_volume_drop_per_category"
    }
}

# Streaming Configuration
STREAMING_CONFIG = {
    "trigger_interval": "30 seconds",  # Microbatch interval
    "output_mode": "append"
}

# KPI Configuration
KPI_CONFIG = {
    "active_orders": {
        "lookback_days": 180,  # 6 months
        "active_statuses": ["PENDING", "PROCESSING", "SHIPPED"]
    },
    "order_volume_drop": {
        "current_period_days": 90,  # Last 3 months
        "previous_period_start_days": 180,  # 6 months ago
        "previous_period_end_days": 90  # 3 months ago
    }
}

# Spark Configuration
SPARK_CONFIG = {
    "app_name_prefix": "OrderAnalytics",
    "log_level": "WARN"
}

# Write Configuration (for Unity Catalog managed tables)
WRITE_CONFIG = {
    "silver": {
        "merge_schema": False,  # Set to True for development, False for production
        "quality_mode": "enforced"  # Options: enforced, optional, disabled
    },
    "gold": {
        "merge_schema": False,  # Set to True for development, False for production
        "quality_mode": "enforced"
    }
}

# Pipeline Configuration for Spark Declarative Pipelines
PIPELINE_CONFIG = {
    "name": "order_analytics_pipeline",
    "target": CATALOG_NAME,
    "storage": f"/mnt/delta/{CATALOG_NAME}/pipeline_storage",
    "configuration": {
        "spark.sql.shuffle.partitions": "8",
        "pipelines.trigger.interval": "30 seconds"
    }
}
