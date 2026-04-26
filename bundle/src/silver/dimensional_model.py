"""
Silver Layer: Dimensional Model Processing
Orchestrates the creation of dimension and fact tables
"""

from pyspark.sql import SparkSession
from silver.dimension_tables import (
    process_customer_dimension,
    process_product_dimension
)
from silver.fact_tables import (
    process_order_fact_with_dimensions
)


def process_dimensional_model(
    spark,
    bronze_paths: dict,
    silver_paths: dict,
    table_names: dict,
    merge_schema: bool = False
):
    """
    Process complete dimensional model: dimensions and fact tables
    
    Args:
        spark: SparkSession object
        bronze_paths: Dictionary with bronze layer paths
        silver_paths: Dictionary with silver layer paths
        table_names: Dictionary with table names
        merge_schema: Whether to merge schema
    """
    try:
        print("=" * 60)
        print("Starting Dimensional Model Processing")
        print("=" * 60)
        
        # Step 1: Process dimension tables
        print("\n--- Step 1: Processing Dimension Tables ---")
        
        # Customer dimension
        if "customers" in bronze_paths and "customer_dim" in silver_paths:
            process_customer_dimension(
                spark,
                bronze_paths["customers"],
                silver_paths["customer_dim"],
                table_names.get("customer_dim"),
                merge_schema
            )
        
        # Product dimension
        if "products" in bronze_paths and "product_dim" in silver_paths:
            process_product_dimension(
                spark,
                bronze_paths["products"],
                silver_paths["product_dim"],
                table_names.get("product_dim"),
                merge_schema
            )
        
        # Step 2: Process fact table with joins
        print("\n--- Step 2: Processing Fact Table with Dimensional Joins ---")
        
        if "orders" in bronze_paths and "order_fact" in silver_paths:
            process_order_fact_with_dimensions(
                spark,
                bronze_paths["orders"],
                silver_paths["customer_dim"],
                silver_paths["product_dim"],
                silver_paths["order_fact"],
                table_names.get("order_fact"),
                merge_schema
            )
        
        print("\n" + "=" * 60)
        print("Dimensional Model Processing Completed Successfully")
        print("=" * 60)
        
    except Exception as e:
        print(f"Error in dimensional model processing: {str(e)}")
        raise

