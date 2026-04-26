"""
Configuration file for Order Analytics project
Contains all configuration parameters for Bronze, Silver, and Gold layers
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

# Delta Lake Paths
DELTA_PATHS = {
    "bronze": {
        "orders": "/mnt/delta/order_analytics/bronze/orders_raw",
        "customers": "/mnt/delta/order_analytics/bronze/customers_raw",
        "products": "/mnt/delta/order_analytics/bronze/products_raw",
        "checkpoints": {
            "orders": "/mnt/delta/checkpoints/bronze/orders",
            "customers": "/mnt/delta/checkpoints/bronze/customers",
            "products": "/mnt/delta/checkpoints/bronze/products"
        }
    },
    "silver": {
        "order_fact": "/mnt/delta/order_analytics/silver/order_fact",
        "customer_dim": "/mnt/delta/order_analytics/silver/customer_dim",
        "product_dim": "/mnt/delta/order_analytics/silver/product_dim"
    },
    "gold": {
        "base_path": "/mnt/delta/order_analytics/gold",
        "active_orders_per_region": "/mnt/delta/order_analytics/gold/active_orders_per_region",
        "order_volume_drop_per_category": "/mnt/delta/order_analytics/gold/order_volume_drop_per_category"
    }
}

# Table Names (for catalog registration)
TABLE_NAMES = {
    "bronze": {
        "orders": "bronze.orders_raw",
        "customers": "bronze.customers_raw",
        "products": "bronze.products_raw"
    },
    "silver": {
        "order_fact": "silver.order_fact",
        "customer_dim": "silver.customer_dim",
        "product_dim": "silver.product_dim"
    },
    "gold": {
        "active_orders_per_region": "gold.active_orders_per_region",
        "order_volume_drop_per_category": "gold.order_volume_drop_per_category"
    }
}

# Streaming Configuration
STREAMING_CONFIG = {
    "trigger_interval": "30 seconds",  # Microbatch interval
    "output_mode": "append",
    "checkpoint_location": DELTA_PATHS["bronze"]["checkpoints"]["orders"]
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
    "log_level": "WARN",
    "extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog"
}

# Write Configuration
WRITE_CONFIG = {
    "silver": {
        "merge_schema": False  # Set to True for development, False for production (strict schema enforcement)
    },
    "gold": {
        "merge_schema": False  # Set to True for development, False for production (strict schema enforcement)
    }
}

