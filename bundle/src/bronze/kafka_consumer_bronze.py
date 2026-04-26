"""
Bronze Layer: Kafka Consumer for Order Status
Reads order status messages from Kafka in microbatches using Spark Structured Streaming
and writes raw data to Delta Lake.
"""

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from pyspark.sql.functions import col, current_timestamp, from_json, lit
from delta.tables import DeltaTable
import json


def read_from_kafka(spark, kafka_bootstrap_servers: str, topic: str, starting_offset: str = "latest"):
    """
    Read data from Kafka topic using Structured Streaming
    
    Args:
        spark: SparkSession
        kafka_bootstrap_servers: Kafka bootstrap servers (e.g., "localhost:9092")
        topic: Kafka topic name
        starting_offset: Starting offset (latest, earliest, or specific offset)
    
    Returns:
        Streaming DataFrame
    """
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
        .option("subscribe", topic) \
        .option("startingOffsets", starting_offset) \
        .option("failOnDataLoss", "false") \
        .load()
    
    return df


def transform_kafka_data(kafka_df):
    """
    Transform Kafka data to extract JSON payload
    
    Args:
        kafka_df: Kafka streaming DataFrame
    
    Returns:
        Transformed DataFrame with JSON extracted
    """
    # Convert Kafka value to string
    json_df = kafka_df.select(
        col("key").cast("string").alias("message_key"),
        col("value").cast("string").alias("json_payload"),
        col("timestamp").alias("kafka_timestamp"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset"),
        current_timestamp().alias("ingestion_timestamp")
    ).filter(col("json_payload").isNotNull())
    
    return json_df


def write_to_delta_lake(stream_df, output_path: str, checkpoint_location: str, table_name: str = None):
    """
    Write streaming data to Delta Lake
    
    Args:
        stream_df: Streaming DataFrame
        output_path: Path to Delta Lake table
        checkpoint_location: Checkpoint location for streaming
        table_name: Optional table name for catalog registration (table must exist first)
    
    Returns:
        StreamingQuery object
    """
    # If table_name is provided, write to table (table must exist first)
    if table_name:
        query = stream_df.writeStream \
            .format("delta") \
            .outputMode("append") \
            .option("checkpointLocation", checkpoint_location) \
            .table(table_name) \
            .trigger(processingTime="30 seconds") \
            .start()
    else:
        # Write to path if no table name provided
        query = stream_df.writeStream \
            .format("delta") \
            .outputMode("append") \
            .option("checkpointLocation", checkpoint_location) \
            .option("path", output_path) \
            .trigger(processingTime="30 seconds") \
            .start()
    
    return query


# Note: This module is designed to be called from main.py
# The Spark session should be passed from the main.py orchestrator
# The main() function is kept for backward compatibility but is deprecated
