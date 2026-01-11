"""
Silver Layer: Dimension Tables Processing
Creates dimension tables from bronze layer data and performs dimensional modeling
"""

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, 
    DoubleType, TimestampType, DateType, BooleanType
)
from pyspark.sql.functions import (
    col, from_json, trim, upper, lower, coalesce, current_timestamp,
    to_date, to_timestamp, when
)
from pyspark.sql.window import Window


def define_customer_schema():
    """Define schema for customer JSON structure"""
    schema = StructType([
        StructField("customer_id", StringType(), False),
        StructField("customer_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("phone", StringType(), True),
        StructField("address", StringType(), True),
        StructField("city", StringType(), True),
        StructField("state", StringType(), True),
        StructField("country", StringType(), True),
        StructField("postal_code", StringType(), True),
        StructField("customer_segment", StringType(), True),
        StructField("created_at", StringType(), True),
        StructField("updated_at", StringType(), True)
    ])
    return schema


def define_product_schema():
    """Define schema for product JSON structure"""
    schema = StructType([
        StructField("product_id", StringType(), False),
        StructField("product_name", StringType(), True),
        StructField("product_category", StringType(), True),
        StructField("brand", StringType(), True),
        StructField("description", StringType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("cost_price", DoubleType(), True),
        StructField("sku", StringType(), True),
        StructField("created_at", StringType(), True),
        StructField("updated_at", StringType(), True)
    ])
    return schema


def process_customer_dimension(spark, customer_bronze_path: str, customer_dim_path: str, table_name: str = None, merge_schema: bool = False):
    """
    Process customer dimension table from bronze customer data
    
    Args:
        spark: SparkSession object
        customer_bronze_path: Path to bronze customer table
        customer_dim_path: Path to silver customer dimension table
        table_name: Optional table name for catalog registration
        merge_schema: Whether to merge schema
    """
    try:
        # Read from bronze
        print(f"Reading customer data from Bronze: {customer_bronze_path}")
        customer_bronze_df = spark.read.format("delta").load(customer_bronze_path)
        
        if customer_bronze_df.count() == 0:
            print("No customer data in Bronze layer")
            return
        
        # Define schema
        schema = define_customer_schema()
        
        # Parse JSON
        parsed_df = customer_bronze_df.select(
            "*",
            from_json(col("json_payload"), schema).alias("customer_data")
        )
        
        # Extract and clean customer data
        customer_df = parsed_df.select(
            col("customer_data.customer_id").alias("customer_id"),
            col("customer_data.customer_name").alias("customer_name"),
            col("customer_data.email").alias("email"),
            col("customer_data.phone").alias("phone"),
            col("customer_data.address").alias("address"),
            col("customer_data.city").alias("city"),
            col("customer_data.state").alias("state"),
            col("customer_data.country").alias("country"),
            col("customer_data.postal_code").alias("postal_code"),
            col("customer_data.customer_segment").alias("customer_segment"),
            col("customer_data.created_at").alias("created_at"),
            col("customer_data.updated_at").alias("updated_at")
        ).filter(col("customer_id").isNotNull())
        
        # Clean and standardize
        customer_dim_df = customer_df \
            .withColumn("customer_id", trim(upper(col("customer_id")))) \
            .withColumn("customer_name", trim(col("customer_name"))) \
            .withColumn("email", trim(lower(col("email")))) \
            .withColumn("phone", trim(col("phone"))) \
            .withColumn("city", trim(upper(col("city")))) \
            .withColumn("state", trim(upper(col("state")))) \
            .withColumn("country", trim(upper(col("country")))) \
            .withColumn("customer_segment", trim(upper(col("customer_segment")))) \
            .withColumn("created_at_parsed",
                       coalesce(
                           to_timestamp(col("created_at"), "yyyy-MM-dd HH:mm:ss"),
                           to_timestamp(col("created_at"), "yyyy-MM-dd'T'HH:mm:ss")
                       )) \
            .withColumn("updated_at_parsed",
                       coalesce(
                           to_timestamp(col("updated_at"), "yyyy-MM-dd HH:mm:ss"),
                           to_timestamp(col("updated_at"), "yyyy-MM-dd'T'HH:mm:ss")
                       )) \
            .withColumn("dim_processed_at", current_timestamp()) \
            .select(
                col("customer_id"),
                col("customer_name"),
                col("email"),
                col("phone"),
                col("address"),
                col("city"),
                col("state"),
                col("country"),
                col("postal_code"),
                col("customer_segment"),
                col("created_at_parsed").alias("created_at"),
                col("updated_at_parsed").alias("updated_at"),
                col("dim_processed_at")
            ) \
            .dropDuplicates(["customer_id"])  # Deduplicate by customer_id
        
        # Write to silver
        print(f"Writing customer dimension to Silver: {customer_dim_path}")
        writer = customer_dim_df.write \
            .format("delta") \
            .mode("append")
        
        if merge_schema:
            writer = writer.option("mergeSchema", "true")
        
        writer.save(customer_dim_path)
        
        # Register table
        if table_name:
            spark.sql(f"""
                CREATE TABLE IF NOT EXISTS {table_name}
                USING DELTA
                LOCATION '{customer_dim_path}'
            """)
        
        print("Customer dimension processing completed")
        
    except Exception as e:
        print(f"Error processing customer dimension: {str(e)}")
        raise


def process_product_dimension(spark, product_bronze_path: str, product_dim_path: str, table_name: str = None, merge_schema: bool = False):
    """
    Process product dimension table from bronze product data
    
    Args:
        spark: SparkSession object
        product_bronze_path: Path to bronze product table
        product_dim_path: Path to silver product dimension table
        table_name: Optional table name for catalog registration
        merge_schema: Whether to merge schema
    """
    try:
        # Read from bronze
        print(f"Reading product data from Bronze: {product_bronze_path}")
        product_bronze_df = spark.read.format("delta").load(product_bronze_path)
        
        if product_bronze_df.count() == 0:
            print("No product data in Bronze layer")
            return
        
        # Define schema
        schema = define_product_schema()
        
        # Parse JSON
        parsed_df = product_bronze_df.select(
            "*",
            from_json(col("json_payload"), schema).alias("product_data")
        )
        
        # Extract and clean product data
        product_df = parsed_df.select(
            col("product_data.product_id").alias("product_id"),
            col("product_data.product_name").alias("product_name"),
            col("product_data.product_category").alias("product_category"),
            col("product_data.brand").alias("brand"),
            col("product_data.description").alias("description"),
            col("product_data.unit_price").alias("unit_price"),
            col("product_data.cost_price").alias("cost_price"),
            col("product_data.sku").alias("sku"),
            col("product_data.created_at").alias("created_at"),
            col("product_data.updated_at").alias("updated_at")
        ).filter(col("product_id").isNotNull())
        
        # Clean and standardize
        product_dim_df = product_df \
            .withColumn("product_id", trim(upper(col("product_id")))) \
            .withColumn("product_name", trim(col("product_name"))) \
            .withColumn("product_category", trim(upper(col("product_category")))) \
            .withColumn("brand", trim(upper(col("brand")))) \
            .withColumn("sku", trim(upper(col("sku")))) \
            .withColumn("unit_price", 
                       when(col("unit_price").isNull() | (col("unit_price") < 0), 0.0)
                       .otherwise(col("unit_price"))) \
            .withColumn("cost_price",
                       when(col("cost_price").isNull() | (col("cost_price") < 0), 0.0)
                       .otherwise(col("cost_price"))) \
            .withColumn("created_at_parsed",
                       coalesce(
                           to_timestamp(col("created_at"), "yyyy-MM-dd HH:mm:ss"),
                           to_timestamp(col("created_at"), "yyyy-MM-dd'T'HH:mm:ss")
                       )) \
            .withColumn("updated_at_parsed",
                       coalesce(
                           to_timestamp(col("updated_at"), "yyyy-MM-dd HH:mm:ss"),
                           to_timestamp(col("updated_at"), "yyyy-MM-dd'T'HH:mm:ss")
                       )) \
            .withColumn("dim_processed_at", current_timestamp()) \
            .select(
                col("product_id"),
                col("product_name"),
                col("product_category"),
                col("brand"),
                col("description"),
                col("unit_price"),
                col("cost_price"),
                col("sku"),
                col("created_at_parsed").alias("created_at"),
                col("updated_at_parsed").alias("updated_at"),
                col("dim_processed_at")
            ) \
            .dropDuplicates(["product_id"])  # Deduplicate by product_id
        
        # Write to silver
        print(f"Writing product dimension to Silver: {product_dim_path}")
        writer = product_dim_df.write \
            .format("delta") \
            .mode("append")
        
        if merge_schema:
            writer = writer.option("mergeSchema", "true")
        
        writer.save(product_dim_path)
        
        # Register table
        if table_name:
            spark.sql(f"""
                CREATE TABLE IF NOT EXISTS {table_name}
                USING DELTA
                LOCATION '{product_dim_path}'
            """)
        
        print("Product dimension processing completed")
        
    except Exception as e:
        print(f"Error processing product dimension: {str(e)}")
        raise

