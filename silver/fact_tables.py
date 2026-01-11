"""
Silver Layer: Fact Tables Processing
Creates fact tables with dimensional joins from bronze layer data
"""

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
from pyspark.sql.functions import (
    col, from_json, trim, upper, coalesce, current_timestamp,
    to_date, to_timestamp, when
)
from silver.data_cleaning_silver import (
    define_order_status_schema,
    parse_json_payload,
    clean_and_transform
)


def process_order_fact_with_dimensions(
    spark, 
    orders_bronze_path: str,
    customer_dim_path: str,
    product_dim_path: str,
    order_fact_path: str,
    table_name: str = None,
    merge_schema: bool = False
):
    """
    Process order fact table with dimensional joins
    
    Args:
        spark: SparkSession object
        orders_bronze_path: Path to bronze orders table
        customer_dim_path: Path to silver customer dimension table
        product_dim_path: Path to silver product dimension table
        order_fact_path: Path to silver order fact table
        table_name: Optional table name for catalog registration
        merge_schema: Whether to merge schema
    """
    try:
        # Read from bronze orders
        print(f"Reading orders from Bronze: {orders_bronze_path}")
        orders_bronze_df = spark.read.format("delta").load(orders_bronze_path)
        
        if orders_bronze_df.count() == 0:
            print("No order data in Bronze layer")
            return
        
        # Read dimension tables
        print("Reading dimension tables...")
        customer_dim_df = spark.read.format("delta").load(customer_dim_path)
        product_dim_df = spark.read.format("delta").load(product_dim_path)
        
        # Define schema and parse orders
        schema = define_order_status_schema()
        parsed_orders_df = parse_json_payload(orders_bronze_df, schema)
        
        # Clean and transform orders (keeping existing logic)
        print("Cleaning and transforming order data...")
        cleaned_orders_df = clean_and_transform(parsed_orders_df)
        
        # Prepare orders for join (standardize keys)
        orders_for_join = cleaned_orders_df \
            .withColumn("customer_id_join", trim(upper(col("customer_id")))) \
            .withColumn("product_id_join", trim(upper(col("product_id"))))
        
        # Prepare dimensions for join
        customer_dim_join = customer_dim_df \
            .withColumnRenamed("customer_id", "customer_id_dim") \
            .select(
                col("customer_id_dim"),
                col("customer_name"),
                col("customer_segment"),
                col("city").alias("customer_city"),
                col("state").alias("customer_state"),
                col("country").alias("customer_country")
            )
        
        product_dim_join = product_dim_df \
            .withColumnRenamed("product_id", "product_id_dim") \
            .select(
                col("product_id_dim"),
                col("product_category").alias("dim_product_category"),
                col("brand"),
                col("sku")
            )
        
        # Join with dimensions (left joins to keep all orders even if dimension data missing)
        print("Joining with dimension tables...")
        order_fact_df = orders_for_join \
            .join(
                customer_dim_join,
                orders_for_join["customer_id_join"] == customer_dim_join["customer_id_dim"],
                "left"
            ) \
            .join(
                product_dim_join,
                orders_for_join["product_id_join"] == product_dim_join["product_id_dim"],
                "left"
            ) \
            .select(
                # Order fact measures
                col("order_id"),
                col("customer_id"),
                col("product_id"),
                col("order_date"),
                col("order_status"),
                col("quantity"),
                col("unit_price"),
                col("total_amount"),
                col("payment_method"),
                col("payment_status"),
                col("region"),
                col("shipping_address"),
                col("created_at"),
                col("updated_at"),
                col("is_active"),
                # Customer dimension attributes
                col("customer_name"),
                col("customer_segment"),
                col("customer_city"),
                col("customer_state"),
                col("customer_country"),
                # Product dimension attributes
                coalesce(col("dim_product_category"), col("product_category")).alias("product_category"),
                col("brand"),
                col("product_name"),
                col("sku"),
                # Metadata
                col("ingestion_timestamp"),
                col("silver_processed_at")
            )
        
        # Write to silver
        print(f"Writing order fact table to Silver: {order_fact_path}")
        writer = order_fact_df.write \
            .format("delta") \
            .mode("append")
        
        if merge_schema:
            writer = writer.option("mergeSchema", "true")
        
        writer.save(order_fact_path)
        
        # Register table
        if table_name:
            spark.sql(f"""
                CREATE TABLE IF NOT EXISTS {table_name}
                USING DELTA
                LOCATION '{order_fact_path}'
            """)
        
        print("Order fact table processing completed")
        
    except Exception as e:
        print(f"Error processing order fact table: {str(e)}")
        raise

