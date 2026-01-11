"""
Gold Layer: KPI Aggregations
Performs aggregations for business KPIs:
1. Number of active orders since last 6 months for every region
2. Analyze drop in order volume per product category
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, sum as spark_sum, avg, 
    when, datediff, current_date, date_sub,
    year, month, quarter, rank, window,
    lag, lead, expr, coalesce, lit
)
from pyspark.sql.window import Window
from delta.tables import DeltaTable
from datetime import datetime, timedelta


def read_from_silver(spark, silver_path: str):
    """Read data from Silver Delta Lake table"""
    df = spark.read.format("delta").load(silver_path)
    return df


def kpi_active_orders_per_region(df):
    """
    KPI 1: Number of active orders since last 6 months for every region
    
    Active orders are defined as orders with status: PENDING, PROCESSING, SHIPPED
    
    Args:
        df: Silver layer DataFrame
    
    Returns:
        DataFrame with active orders count per region
    """
    # Calculate 6 months ago date
    six_months_ago = date_sub(current_date(), 180)  # Approximately 6 months
    
    active_orders_df = df \
        .filter(col("order_date") >= six_months_ago) \
        .filter(col("is_active") == True) \
        .groupBy("region") \
        .agg(
            count("*").alias("active_orders_count"),
            spark_sum("total_amount").alias("total_active_order_value")
        ) \
        .withColumn("kpi_date", current_date()) \
        .withColumn("lookback_period_days", lit(180)) \
        .select(
            col("kpi_date"),
            col("region"),
            col("active_orders_count"),
            col("total_active_order_value"),
            col("lookback_period_days")
        ) \
        .orderBy(col("active_orders_count").desc())
    
    return active_orders_df


def kpi_order_volume_drop_per_category(df):
    """
    KPI 2: Analyze drop in order volume per product category
    
    Compares current period (last 3 months) with previous period (3-6 months ago)
    to calculate percentage drop in order volume
    
    Args:
        df: Silver layer DataFrame
    
    Returns:
        DataFrame with order volume drop analysis per category
    """
    # Define time periods
    six_months_ago = date_sub(current_date(), 180)
    three_months_ago = date_sub(current_date(), 90)
    
    # Filter data for the last 6 months
    recent_df = df.filter(
        (col("order_date") >= six_months_ago) & 
        (col("order_date") < current_date())
    )
    
    # Calculate current period (last 3 months) aggregations
    current_period_df = recent_df \
        .filter(col("order_date") >= three_months_ago) \
        .groupBy("product_category") \
        .agg(
            count("*").alias("current_order_count"),
            spark_sum("quantity").alias("current_total_quantity"),
            spark_sum("total_amount").alias("current_total_amount")
        )
    
    # Calculate previous period (3-6 months ago) aggregations
    previous_period_df = recent_df \
        .filter(
            (col("order_date") >= six_months_ago) & 
            (col("order_date") < three_months_ago)
        ) \
        .groupBy("product_category") \
        .agg(
            count("*").alias("previous_order_count"),
            spark_sum("quantity").alias("previous_total_quantity"),
            spark_sum("total_amount").alias("previous_total_amount")
        )
    
    # Join current and previous period data
    volume_comparison_df = current_period_df \
        .join(previous_period_df, on="product_category", how="full_outer") \
        .withColumn("current_order_count", coalesce(col("current_order_count"), lit(0))) \
        .withColumn("previous_order_count", coalesce(col("previous_order_count"), lit(0))) \
        .withColumn("current_total_quantity", coalesce(col("current_total_quantity"), lit(0))) \
        .withColumn("previous_total_quantity", coalesce(col("previous_total_quantity"), lit(0))) \
        .withColumn(
            "order_count_drop",
            when(col("previous_order_count") > 0,
                 ((col("current_order_count") - col("previous_order_count")) / col("previous_order_count")) * 100)
            .otherwise(0.0)
        ) \
        .withColumn(
            "quantity_drop_percentage",
            when(col("previous_total_quantity") > 0,
                 ((col("current_total_quantity") - col("previous_total_quantity")) / col("previous_total_quantity")) * 100)
            .otherwise(0.0)
        ) \
        .withColumn("kpi_date", current_date()) \
        .select(
            col("kpi_date"),
            col("product_category"),
            col("current_order_count"),
            col("previous_order_count"),
            col("order_count_drop"),
            col("current_total_quantity"),
            col("previous_total_quantity"),
            col("quantity_drop_percentage")
        ) \
        .orderBy(col("order_count_drop").asc())  # Order by drop percentage (most negative first)
    
    volume_drop_df = volume_comparison_df
    
    return volume_drop_df


def write_to_gold(df, gold_path: str, table_name: str = None, mode: str = "overwrite", merge_schema: bool = False):
    """
    Write aggregated KPI data to Gold Delta Lake table
    
    Args:
        df: Aggregated DataFrame
        gold_path: Path to Gold Delta Lake table
        table_name: Optional table name for catalog registration
        mode: Write mode (append, overwrite, etc.)
        merge_schema: Whether to merge schema (default: False for strict schema enforcement)
    """
    writer = df.write \
        .format("delta") \
        .mode(mode)
    
    if merge_schema:
        writer = writer.option("mergeSchema", "true")
    
    writer.save(gold_path)
    
    # Register as table if table_name is provided
    if table_name:
        spark = df.sparkSession
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {table_name}
            USING DELTA
            LOCATION '{gold_path}'
        """)


def process_silver_to_gold(spark, silver_path: str, gold_base_path: str, merge_schema: bool = False):
    """
    Main processing function to transform Silver to Gold
    
    Args:
        spark: SparkSession object
        silver_path: Path to Silver Delta Lake table
        gold_base_path: Base path for Gold Delta Lake tables
        merge_schema: Whether to merge schema (default: False for strict schema enforcement)
    """
    try:
        # Read from Silver
        print(f"Reading from Silver: {silver_path}")
        silver_df = read_from_silver(spark, silver_path)
        
        record_count = silver_df.count()
        if record_count == 0:
            print("No data in Silver layer")
            return
        
        print(f"Found {record_count} records in Silver layer")
        
        # KPI 1: Active orders per region
        print("\nCalculating KPI 1: Active orders per region...")
        active_orders_kpi = kpi_active_orders_per_region(silver_df)
        
        gold_path_kpi1 = f"{gold_base_path}/active_orders_per_region"
        table_name_kpi1 = "gold.active_orders_per_region"
        
        print(f"Writing KPI 1 to Gold: {gold_path_kpi1}")
        write_to_gold(active_orders_kpi, gold_path_kpi1, table_name_kpi1, merge_schema=merge_schema)
        
        # Display sample results
        print("\n=== KPI 1: Active Orders per Region (Sample) ===")
        active_orders_kpi.show(10, truncate=False)
        
        # KPI 2: Order volume drop per category
        print("\nCalculating KPI 2: Order volume drop per category...")
        volume_drop_kpi = kpi_order_volume_drop_per_category(silver_df)
        
        gold_path_kpi2 = f"{gold_base_path}/order_volume_drop_per_category"
        table_name_kpi2 = "gold.order_volume_drop_per_category"
        
        print(f"Writing KPI 2 to Gold: {gold_path_kpi2}")
        write_to_gold(volume_drop_kpi, gold_path_kpi2, table_name_kpi2, merge_schema=merge_schema)
        
        # Display sample results
        print("\n=== KPI 2: Order Volume Drop per Category (Sample) ===")
        volume_drop_kpi.show(10, truncate=False)
        
        print("\nGold layer processing completed successfully")
        
    except Exception as e:
        print(f"Error in Gold layer processing: {str(e)}")
        raise


# Note: This module is designed to be called from main.py
# The Spark session should be passed from the main.py orchestrator
# The main() function is kept for backward compatibility but is deprecated
