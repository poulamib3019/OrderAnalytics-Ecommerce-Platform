"""
Main entry point for Order Analytics Pipeline
Initializes Spark session with Delta Lake support and orchestrates the Medallion architecture layers
"""

import sys
from utils.spark_utils import create_spark_session
from config.config import (
    KAFKA_CONFIG, DELTA_PATHS, TABLE_NAMES, 
    STREAMING_CONFIG, SPARK_CONFIG, WRITE_CONFIG
)

# Note: Bronze layer now uses multi_topic_consumer module
# Import statements moved into functions to avoid circular dependencies


def run_bronze_layer(spark):
    """
    Run Bronze layer: Kafka consumer to Delta Lake
    
    Args:
        spark: SparkSession object
    """
    print("=" * 60)
    print("Starting Bronze Layer Processing")
    print("=" * 60)
    
    try:
        # Use multi-topic consumer for bronze layer
        from bronze.multi_topic_consumer import run_bronze_multi_topic
        
        bronze_paths = {
            "orders": DELTA_PATHS['bronze']['orders'],
            "customers": DELTA_PATHS['bronze']['customers'],
            "products": DELTA_PATHS['bronze']['products'],
            "checkpoints": DELTA_PATHS['bronze']['checkpoints']
        }
        
        bronze_table_names = {
            "orders": TABLE_NAMES['bronze']['orders'],
            "customers": TABLE_NAMES['bronze']['customers'],
            "products": TABLE_NAMES['bronze']['products']
        }
        
        run_bronze_multi_topic(spark, KAFKA_CONFIG, bronze_paths, bronze_table_names)
        
    except KeyboardInterrupt:
        print("Bronze layer streaming stopped by user")
    except Exception as e:
        print(f"Error in Bronze layer: {str(e)}")
        raise


def run_silver_layer(spark):
    """
    Run Silver layer: Dimensional model processing with dimension and fact tables
    
    Args:
        spark: SparkSession object
    """
    print("=" * 60)
    print("Starting Silver Layer Processing (Dimensional Model)")
    print("=" * 60)
    
    try:
        # Use the dimensional model processor
        from silver.dimensional_model import process_dimensional_model
        
        bronze_paths = {
            "orders": DELTA_PATHS['bronze']['orders'],
            "customers": DELTA_PATHS['bronze']['customers'],
            "products": DELTA_PATHS['bronze']['products']
        }
        
        silver_paths = {
            "order_fact": DELTA_PATHS['silver']['order_fact'],
            "customer_dim": DELTA_PATHS['silver']['customer_dim'],
            "product_dim": DELTA_PATHS['silver']['product_dim']
        }
        
        table_names = {
            "order_fact": TABLE_NAMES['silver']['order_fact'],
            "customer_dim": TABLE_NAMES['silver']['customer_dim'],
            "product_dim": TABLE_NAMES['silver']['product_dim']
        }
        
        merge_schema = WRITE_CONFIG.get("silver", {}).get("merge_schema", False)
        process_dimensional_model(spark, bronze_paths, silver_paths, table_names, merge_schema)
        
    except Exception as e:
        print(f"Error in Silver layer processing: {str(e)}")
        raise


def run_gold_layer(spark):
    """
    Run Gold layer: KPI aggregations
    
    Args:
        spark: SparkSession object
    """
    print("=" * 60)
    print("Starting Gold Layer Processing")
    print("=" * 60)
    
    try:
        # Gold layer reads from order_fact table (instead of order_status_cleaned)
        silver_path = DELTA_PATHS['silver']['order_fact']
        gold_base_path = DELTA_PATHS['gold']['base_path']
        
        # Use the process function from gold layer
        from gold.kpi_aggregations import process_silver_to_gold
        
        merge_schema = WRITE_CONFIG.get("gold", {}).get("merge_schema", False)
        process_silver_to_gold(spark, silver_path, gold_base_path, merge_schema=merge_schema)
        
    except Exception as e:
        print(f"Error in Gold layer processing: {str(e)}")
        raise


def main():
    """
    Main function to orchestrate the Order Analytics pipeline
    """
    # Create Spark session with Delta Lake support
    app_name = f"{SPARK_CONFIG['app_name_prefix']}Pipeline"
    spark = create_spark_session(
        app_name=app_name,
        log_level=SPARK_CONFIG['log_level'],
        enable_streaming=True
    )
    
    try:
        if len(sys.argv) > 1:
            layer = sys.argv[1].lower()
            
            if layer == "bronze":
                run_bronze_layer(spark)
            elif layer == "silver":
                run_silver_layer(spark)
            elif layer == "gold":
                run_gold_layer(spark)
            elif layer == "all":
                # Run all layers sequentially
                # Note: Bronze is a streaming job, so it should run separately
                print("Running Silver and Gold layers...")
                run_silver_layer(spark)
                run_gold_layer(spark)
            else:
                print(f"Unknown layer: {layer}")
                print("Usage: python main.py [bronze|silver|gold|all]")
                sys.exit(1)
        else:
            # Default: run all non-streaming layers
            print("No layer specified. Running Silver and Gold layers...")
            print("To run Bronze (streaming), use: python main.py bronze")
            print("To run specific layer, use: python main.py [bronze|silver|gold]")
            print()
            run_silver_layer(spark)
            run_gold_layer(spark)
            
    except KeyboardInterrupt:
        print("\nPipeline stopped by user")
    except Exception as e:
        print(f"Error in pipeline: {str(e)}")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

