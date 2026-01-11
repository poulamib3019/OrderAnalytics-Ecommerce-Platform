"""
Utility functions for Spark session management
"""

from pyspark.sql import SparkSession


def create_spark_session(app_name: str, log_level: str = "WARN", enable_streaming: bool = True):
    """
    Create Spark session with Delta Lake support
    
    Args:
        app_name: Application name
        log_level: Log level (WARN, INFO, ERROR, etc.)
        enable_streaming: Whether to enable streaming configurations
    
    Returns:
        SparkSession
    """
    builder = SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    
    if enable_streaming:
        builder = builder.config("spark.sql.streaming.schemaInference", "true")
    
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(log_level)
    return spark

