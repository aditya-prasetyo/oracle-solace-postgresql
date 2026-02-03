#!/usr/bin/env python3
"""
PySpark Structured Streaming CDC Pipeline

Reads CDC events from file stream (populated by Solace bridge)
and writes to PostgreSQL using micro-batch processing.
"""

import os
import json
import logging
from datetime import datetime
from typing import Dict, Any

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, from_json, lit, current_timestamp,
    when, expr, to_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType,
    TimestampType, MapType
)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def get_cdc_schema() -> StructType:
    """Define schema for Debezium CDC events."""
    return StructType([
        StructField("before", StringType(), True),
        StructField("after", StringType(), True),
        StructField("source", StructType([
            StructField("version", StringType(), True),
            StructField("connector", StringType(), True),
            StructField("name", StringType(), True),
            StructField("ts_ms", LongType(), True),
            StructField("snapshot", StringType(), True),
            StructField("db", StringType(), True),
            StructField("schema", StringType(), True),
            StructField("table", StringType(), True),
            StructField("txId", StringType(), True),
            StructField("scn", StringType(), True),
        ]), True),
        StructField("op", StringType(), True),
        StructField("ts_ms", LongType(), True),
        StructField("_bridge_timestamp", StringType(), True),
    ])


def get_payload_schema() -> StructType:
    """Define schema for the actual data payload."""
    return StructType([
        StructField("ID", LongType(), True),
        StructField("EVENT_TYPE", StringType(), True),
        StructField("PAYLOAD", StringType(), True),
        StructField("STATUS", StringType(), True),
        StructField("CREATED_AT", StringType(), True),
        StructField("UPDATED_AT", StringType(), True),
    ])


def write_to_postgres(batch_df: DataFrame, batch_id: int, config: Dict[str, str]):
    """
    Write batch to PostgreSQL using JDBC.

    This function is called for each micro-batch.
    """
    if batch_df.isEmpty():
        logger.info(f"Batch {batch_id}: Empty, skipping")
        return

    row_count = batch_df.count()
    logger.info(f"Batch {batch_id}: Processing {row_count} rows")

    jdbc_url = f"jdbc:postgresql://{config['POSTGRES_HOST']}:{config['POSTGRES_PORT']}/{config['POSTGRES_DB']}"

    jdbc_properties = {
        "user": config['POSTGRES_USER'],
        "password": config['POSTGRES_PASSWORD'],
        "driver": "org.postgresql.Driver",
        "batchsize": "100",
        "rewriteBatchedStatements": "true"
    }

    try:
        # Write to target table
        batch_df.write \
            .mode("append") \
            .jdbc(
                url=jdbc_url,
                table="target.events",
                properties=jdbc_properties
            )

        logger.info(f"Batch {batch_id}: Successfully wrote {row_count} rows to PostgreSQL")

    except Exception as e:
        logger.error(f"Batch {batch_id}: Failed to write to PostgreSQL: {e}")
        # Optionally: write to error table or dead letter queue
        raise


def create_spark_session(app_name: str = "CDC-Spark-Pipeline") -> SparkSession:
    """Create and configure Spark session."""

    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.jars", "/opt/bitnami/spark/jars/postgresql-42.6.0.jar") \
        .config("spark.sql.streaming.checkpointLocation", "/opt/spark/checkpoints") \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.streaming.backpressure.enabled", "true") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .getOrCreate()

    # Set log level
    spark.sparkContext.setLogLevel("WARN")

    return spark


def main():
    """Main entry point for PySpark CDC job."""

    logger.info("=" * 60)
    logger.info("Starting PySpark CDC Streaming Pipeline")
    logger.info("=" * 60)

    # Load configuration
    config = {
        'POSTGRES_HOST': os.getenv('POSTGRES_HOST', 'pgbouncer'),
        'POSTGRES_PORT': os.getenv('POSTGRES_PORT', '6432'),
        'POSTGRES_DB': os.getenv('POSTGRES_DB', 'cdc_target'),
        'POSTGRES_USER': os.getenv('POSTGRES_USER', 'cdc_user'),
        'POSTGRES_PASSWORD': os.getenv('POSTGRES_PASSWORD', ''),
        'INPUT_PATH': os.getenv('INPUT_PATH', '/data/cdc/events'),
        'CHECKPOINT_PATH': os.getenv('CHECKPOINT_PATH', '/opt/spark/checkpoints/cdc'),
        'TRIGGER_INTERVAL': os.getenv('SPARK_TRIGGER_INTERVAL', '2 seconds'),
    }

    logger.info(f"PostgreSQL: {config['POSTGRES_HOST']}:{config['POSTGRES_PORT']}/{config['POSTGRES_DB']}")
    logger.info(f"Input Path: {config['INPUT_PATH']}")
    logger.info(f"Trigger Interval: {config['TRIGGER_INTERVAL']}")

    # Create Spark session
    spark = create_spark_session()

    # Define schemas
    cdc_schema = get_cdc_schema()
    payload_schema = get_payload_schema()

    # Read from file stream (JSON files written by Solace bridge)
    raw_stream = spark.readStream \
        .format("json") \
        .schema(cdc_schema) \
        .option("maxFilesPerTrigger", 100) \
        .option("cleanSource", "archive") \
        .option("sourceArchiveDir", f"{config['INPUT_PATH']}/processed") \
        .load(config['INPUT_PATH'])

    # Transform CDC events
    transformed_stream = raw_stream \
        .filter(col("op").isNotNull()) \
        .withColumn(
            "operation",
            when(col("op") == "c", "INSERT")
            .when(col("op") == "u", "UPDATE")
            .when(col("op") == "d", "DELETE")
            .when(col("op") == "r", "SNAPSHOT")
            .otherwise("UNKNOWN")
        ) \
        .withColumn(
            "payload_json",
            when(col("op") == "d", col("before"))
            .otherwise(col("after"))
        ) \
        .filter(col("payload_json").isNotNull()) \
        .withColumn("payload_parsed", from_json(col("payload_json"), payload_schema)) \
        .select(
            col("payload_parsed.ID").alias("id"),
            col("payload_parsed.EVENT_TYPE").alias("event_type"),
            col("payload_parsed.PAYLOAD").alias("payload"),
            col("payload_parsed.STATUS").alias("status"),
            to_timestamp(col("payload_parsed.CREATED_AT")).alias("created_at"),
            to_timestamp(col("payload_parsed.UPDATED_AT")).alias("updated_at"),
            col("operation").alias("cdc_operation"),
            (col("ts_ms") / 1000).cast("timestamp").alias("cdc_timestamp"),
            current_timestamp().alias("cdc_received_at")
        ) \
        .filter(col("id").isNotNull())

    # Write stream to PostgreSQL
    query = transformed_stream.writeStream \
        .foreachBatch(lambda df, batch_id: write_to_postgres(df, batch_id, config)) \
        .outputMode("append") \
        .trigger(processingTime=config['TRIGGER_INTERVAL']) \
        .option("checkpointLocation", config['CHECKPOINT_PATH']) \
        .start()

    logger.info("Streaming query started")
    logger.info(f"Query name: {query.name}")
    logger.info(f"Query ID: {query.id}")

    # Wait for termination
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        logger.info("Received interrupt, stopping...")
        query.stop()

    logger.info("Streaming query terminated")


if __name__ == "__main__":
    main()
