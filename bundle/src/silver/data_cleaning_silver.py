"""
Silver Layer: Data Cleaning and Transformation
Reads raw data from Bronze layer, parses JSON structures, cleans data,
and writes cleaned data to Delta Lake.
"""

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, 
    DoubleType, TimestampType, DateType, BooleanType
)
from pyspark.sql.functions import (
    col, from_json, to_date, when, trim, upper, 
    regexp_replace, coalesce, current_timestamp, 
    year, month, dayofmonth, to_timestamp
)
from delta.tables import DeltaTable
import json


def define_order_status_schema():
    """Define schema for order status JSON structure"""
    schema = StructType([
        StructField("order_id", StringType(), False),
        StructField("customer_id", StringType(), True),
        StructField("order_date", StringType(), True),
        StructField("order_status", StringType(), True),
        StructField("region", StringType(), True),
        StructField("product_category", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("product_name", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("total_amount", DoubleType(), True),
        StructField("shipping_address", StringType(), True),
        StructField("payment_method", StringType(), True),
        StructField("payment_status", StringType(), True),
        StructField("created_at", StringType(), True),
        StructField("updated_at", StringType(), True)
    ])
    return schema


def read_from_bronze(spark, bronze_path: str):
    """Read data from Bronze Delta Lake table"""
    df = spark.read.format("delta").load(bronze_path)
    return df


def parse_json_payload(df, schema):
    """
    Parse JSON payload from Bronze layer
    
    Args:
        df: DataFrame with json_payload column
        schema: Schema for JSON structure
    
    Returns:
        DataFrame with parsed JSON fields
    """
    # Parse JSON payload
    parsed_df = df.select(
        "*",
        from_json(col("json_payload"), schema).alias("order_data")
    )
    
    # Flatten nested structure
    flattened_df = parsed_df.select(
        col("message_key"),
        col("kafka_timestamp"),
        col("kafka_partition"),
        col("kafka_offset"),
        col("ingestion_timestamp"),
        col("order_data.order_id").alias("order_id"),
        col("order_data.customer_id").alias("customer_id"),
        col("order_data.order_date").alias("order_date"),
        col("order_data.order_status").alias("order_status"),
        col("order_data.region").alias("region"),
        col("order_data.product_category").alias("product_category"),
        col("order_data.product_id").alias("product_id"),
        col("order_data.product_name").alias("product_name"),
        col("order_data.quantity").alias("quantity"),
        col("order_data.unit_price").alias("unit_price"),
        col("order_data.total_amount").alias("total_amount"),
        col("order_data.shipping_address").alias("shipping_address"),
        col("order_data.payment_method").alias("payment_method"),
        col("order_data.payment_status").alias("payment_status"),
        col("order_data.created_at").alias("created_at"),
        col("order_data.updated_at").alias("updated_at")
    ).filter(col("order_id").isNotNull())  # Filter out invalid records
    
    return flattened_df


def clean_and_transform(df):
    """
    Clean and transform data
    
    Args:
        df: DataFrame with parsed order data
    
    Returns:
        Cleaned DataFrame
    """
    cleaned_df = df \
        .withColumn("order_id", trim(upper(col("order_id")))) \
        .withColumn("customer_id", trim(upper(col("customer_id")))) \
        .withColumn("order_status", trim(upper(col("order_status")))) \
        .withColumn("region", trim(upper(col("region")))) \
        .withColumn("product_category", trim(upper(col("product_category")))) \
        .withColumn("product_name", trim(col("product_name"))) \
        .withColumn("payment_method", trim(upper(col("payment_method")))) \
        .withColumn("payment_status", trim(upper(col("payment_status")))) \
        .withColumn("shipping_address", trim(col("shipping_address"))) \
        .withColumn("order_date_parsed",  # Convert date strings to proper date/timestamp types 
                   coalesce(
                       to_date(col("order_date"), "yyyy-MM-dd"),
                       to_date(col("order_date"), "yyyy-MM-dd HH:mm:ss"),
                       to_date(col("order_date"), "dd-MM-yyyy")
                   )) \
        .withColumn("created_at_parsed",
                   coalesce(
                       to_timestamp(col("created_at"), "yyyy-MM-dd HH:mm:ss"),
                       to_timestamp(col("created_at"), "yyyy-MM-dd'T'HH:mm:ss"),
                       to_timestamp(col("created_at"), "dd-MM-yyyy HH:mm:ss")
                   )) \
        .withColumn("updated_at_parsed",
                   coalesce(
                       to_timestamp(col("updated_at"), "yyyy-MM-dd HH:mm:ss"),
                       to_timestamp(col("updated_at"), "yyyy-MM-dd'T'HH:mm:ss"),
                       to_timestamp(col("updated_at"), "dd-MM-yyyy HH:mm:ss")
                   )) \
        .withColumn("quantity",  # Data validation and cleaning 
                   when(col("quantity").isNull() | (col("quantity") < 0), 0)
                   .otherwise(col("quantity"))) \
        .withColumn("unit_price",
                   when(col("unit_price").isNull() | (col("unit_price") < 0), 0.0)
                   .otherwise(col("unit_price"))) \
        .withColumn("total_amount",
                   when(col("total_amount").isNull() | (col("total_amount") < 0), 0.0)
                   .otherwise(col("total_amount"))) \
        .withColumn("order_status",  # Standardize order status values
                   when(col("order_status").isin(["PENDING", "PROCESSING", "SHIPPED", "DELIVERED", "CANCELLED"]), 
                        col("order_status"))
                   .when(col("order_status").like("%PEND%"), "PENDING")
                   .when(col("order_status").like("%PROCESS%"), "PROCESSING")
                   .when(col("order_status").like("%SHIP%"), "SHIPPED")
                   .when(col("order_status").like("%DELIVER%"), "DELIVERED")
                   .when(col("order_status").like("%CANCEL%"), "CANCELLED")
                   .otherwise("UNKNOWN")) \
        .withColumn("silver_processed_at", current_timestamp()) \
        .withColumn("is_active",  # Add processing metadata 
                   when(col("order_status").isin(["PENDING", "PROCESSING", "SHIPPED"]), True)
                   .otherwise(False))
    
    # Select final columns
    final_df = cleaned_df.select(
        col("order_id"),
        col("customer_id"),
        col("order_date_parsed").alias("order_date"),
        col("order_status"),
        col("region"),
        col("product_category"),
        col("product_id"),
        col("product_name"),
        col("quantity"),
        col("unit_price"),
        col("total_amount"),
        col("shipping_address"),
        col("payment_method"),
        col("payment_status"),
        col("created_at_parsed").alias("created_at"),
        col("updated_at_parsed").alias("updated_at"),
        col("ingestion_timestamp"),
        col("silver_processed_at"),
        col("is_active")
    )
    
    return final_df


def write_to_silver(df, silver_path: str, table_name: str = None, mode: str = "append", merge_schema: bool = False):
    """
    Write cleaned data to Silver Delta Lake table
    
    Args:
        df: Cleaned DataFrame
        silver_path: Path to Silver Delta Lake table
        table_name: Optional table name for catalog registration
        mode: Write mode (append, overwrite, etc.)
        merge_schema: Whether to merge schema (default: False for strict schema enforcement)
    """
    writer = df.write \
        .format("delta") \
        .mode(mode)
    
    if merge_schema:
        writer = writer.option("mergeSchema", "true")
    
    writer.save(silver_path)
    
    # Register as table if table_name is provided
    if table_name:
        spark = df.sparkSession
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {table_name}
            USING DELTA
            LOCATION '{silver_path}'
        """)


def process_bronze_to_silver(spark, bronze_path: str, silver_path: str, table_name: str = None, merge_schema: bool = False):
    """
    Main processing function to transform Bronze to Silver
    
    Args:
        spark: SparkSession object
        bronze_path: Path to Bronze Delta Lake table
        silver_path: Path to Silver Delta Lake table
        table_name: Optional table name for catalog registration
        merge_schema: Whether to merge schema (default: False for strict schema enforcement)
    """
    try:
        # Read from Bronze
        print(f"Reading from Bronze: {bronze_path}")
        bronze_df = read_from_bronze(spark, bronze_path)
        
        record_count = bronze_df.count()
        if record_count == 0:
            print("No new data in Bronze layer")
            return
        
        print(f"Found {record_count} records in Bronze layer")
        
        # Define schema
        schema = define_order_status_schema()
        
        # Parse JSON
        print("Parsing JSON payloads...")
        parsed_df = parse_json_payload(bronze_df, schema)
        
        # Clean and transform
        print("Cleaning and transforming data...")
        cleaned_df = clean_and_transform(parsed_df)
        
        # Write to Silver
        print(f"Writing to Silver: {silver_path}")
        write_to_silver(cleaned_df, silver_path, table_name, merge_schema=merge_schema)
        
        print("Silver layer processing completed successfully")
        
    except Exception as e:
        print(f"Error in Silver layer processing: {str(e)}")
        raise


# Note: This module is designed to be called from main.py
# The Spark session should be passed from the main.py orchestrator
# The main() function is kept for backward compatibility but is deprecated
