"""
Bronze Layer: Multi-Topic Kafka Consumer
Reads data from multiple Kafka topics (orders, customers, products) in microbatches
using Spark Structured Streaming and writes raw data to Delta Lake.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp
from concurrent.futures import ThreadPoolExecutor
import threading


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
    # Ensure table exists before writing
    if table_name:
        spark = stream_df.sparkSession
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {table_name}
            USING DELTA
            LOCATION '{output_path}'
        """)
    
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


def consume_topic(spark, topic_name: str, topic_config: dict, kafka_config: dict, paths: dict, table_names: dict):
    """
    Consume a single Kafka topic and write to Bronze layer
    
    Args:
        spark: SparkSession object
        topic_name: Name of the topic (orders, customers, products)
        topic_config: Topic-specific configuration
        kafka_config: Kafka configuration
        paths: Delta Lake paths configuration
        table_names: Table names configuration
    """
    try:
        print(f"Starting consumption for topic: {topic_name}")
        
        # Read from Kafka
        kafka_df = read_from_kafka(
            spark,
            kafka_config["bootstrap_servers"],
            topic_config,
            kafka_config["starting_offset"]
        )
        
        # Transform data
        transformed_df = transform_kafka_data(kafka_df)
        
        # Get paths and table names
        output_path = paths[topic_name]
        checkpoint_location = paths["checkpoints"][topic_name]
        table_name = table_names[topic_name]
        
        # Write to Delta Lake
        print(f"Writing {topic_name} to Delta Lake: {output_path}")
        query = write_to_delta_lake(
            transformed_df,
            output_path,
            checkpoint_location,
            table_name
        )
        
        # Wait for the stream to finish
        query.awaitTermination()
        
    except KeyboardInterrupt:
        print(f"Streaming stopped for topic: {topic_name}")
    except Exception as e:
        print(f"Error consuming topic {topic_name}: {str(e)}")
        raise


def run_bronze_multi_topic(spark, kafka_config: dict, paths: dict, table_names: dict):
    """
    Run Bronze layer to consume multiple Kafka topics
    
    Args:
        spark: SparkSession object
        kafka_config: Kafka configuration dictionary
        paths: Delta Lake paths configuration
        table_names: Table names configuration
    """
    topics_config = kafka_config.get("topics", {})
    
    # Create separate streaming queries for each topic
    queries = []
    
    for topic_name, topic_value in topics_config.items():
        try:
            print(f"Setting up stream for topic: {topic_name}")
            
            # Read from Kafka
            kafka_df = read_from_kafka(
                spark,
                kafka_config["bootstrap_servers"],
                topic_value,
                kafka_config["starting_offset"]
            )
            
            # Transform data
            transformed_df = transform_kafka_data(kafka_df)
            
            # Get paths and table names
            output_path = paths[topic_name]
            checkpoint_location = paths["checkpoints"][topic_name]
            table_name = table_names[topic_name]
            
            # Ensure table exists
            spark.sql(f"""
                CREATE TABLE IF NOT EXISTS {table_name}
                USING DELTA
                LOCATION '{output_path}'
            """)
            
            # Write to Delta Lake
            print(f"Writing {topic_name} to Delta Lake: {output_path}")
            query = write_to_delta_lake(
                transformed_df,
                output_path,
                checkpoint_location,
                table_name
            )
            
            queries.append((topic_name, query))
            
        except Exception as e:
            print(f"Error setting up stream for topic {topic_name}: {str(e)}")
            raise
    
    # Wait for all queries
    print("All streams started. Waiting for termination...")
    try:
        for topic_name, query in queries:
            query.awaitTermination()
    except KeyboardInterrupt:
        print("Streaming stopped by user")
        for topic_name, query in queries:
            query.stop()

