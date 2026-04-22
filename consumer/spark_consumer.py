"""
spark_consumer.py
-----------------
PySpark Structured Streaming consumer that reads stock price ticks
from a Kafka topic, applies windowed aggregations, and writes results
to two Cassandra tables:

  stock_stream.raw_ticks      — every individual price tick
  stock_stream.aggregated_stats — 5-minute windowed averages and price change %

Usage:
    python consumer/spark_consumer.py
"""

import os
import logging
from dotenv import load_dotenv

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType, TimestampType
)

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)

KAFKA_BROKER        = os.getenv("KAFKA_BROKER", "localhost:9092")
KAFKA_TOPIC         = os.getenv("KAFKA_TOPIC", "stock-prices")
CASSANDRA_HOST      = os.getenv("CASSANDRA_HOST", "localhost")
CASSANDRA_PORT      = os.getenv("CASSANDRA_PORT", "9042")
CASSANDRA_KEYSPACE  = os.getenv("CASSANDRA_KEYSPACE", "stock_stream")
CHECKPOINT_DIR      = "/tmp/spark-checkpoints/stock-streamer"

TICK_SCHEMA = StructType([
    StructField("ticker",    StringType(),    True),
    StructField("price",     DoubleType(),    True),
    StructField("volume",    LongType(),      True),
    StructField("timestamp", StringType(),    True),
    StructField("currency",  StringType(),    True),
])


def create_spark_session() -> SparkSession:
    """Create a SparkSession configured for Kafka and Cassandra."""
    return (
        SparkSession.builder
        .appName("KafkaStockStreamer")
        .master("local[*]")
        # Kafka connector
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1,"
                "com.datastax.spark:spark-cassandra-connector_2.12:3.4.1")
        # Cassandra connection
        .config("spark.cassandra.connection.host", CASSANDRA_HOST)
        .config("spark.cassandra.connection.port", CASSANDRA_PORT)
        # Streaming config
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_DIR)
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def read_kafka_stream(spark: SparkSession):
    """Read raw messages from the Kafka topic as a streaming DataFrame."""
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )


def parse_ticks(raw_df):
    """
    Deserialise Kafka messages from JSON and cast types.
    Returns a structured streaming DataFrame with typed columns.
    """
    return (
        raw_df
        .select(F.from_json(F.col("value").cast("string"), TICK_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn("event_time", F.to_timestamp(F.col("timestamp")))
        .filter(F.col("price").isNotNull())
        .filter(F.col("ticker").isNotNull())
        .withWatermark("event_time", "2 minutes")
    )


def write_raw_ticks(ticks_df, keyspace: str):
    """
    Write every individual price tick to the raw_ticks Cassandra table.
    Uses foreachBatch for Cassandra writes (no native Cassandra sink in Spark OSS).
    """
    def write_batch(batch_df, batch_id):
        if batch_df.count() == 0:
            return
        (
            batch_df
            .select("ticker", "event_time", "price", "volume", "currency")
            .write
            .format("org.apache.spark.sql.cassandra")
            .mode("append")
            .options(table="raw_ticks", keyspace=keyspace)
            .save()
        )
        logger.info(f"[raw_ticks] batch {batch_id}: wrote {batch_df.count()} rows")

    return (
        ticks_df.writeStream
        .foreachBatch(write_batch)
        .option("checkpointLocation", CHECKPOINT_DIR + "/raw_ticks")
        .outputMode("append")
        .start()
    )


def write_aggregated_stats(ticks_df, keyspace: str):
    """
    Compute 5-minute windowed aggregations per ticker and write to
    the aggregated_stats Cassandra table.

    Computes:
      - avg_price: mean price within the window
      - min_price / max_price: price range
      - total_volume: sum of volume
      - price_change_pct: % change from first to last price in window
    """
    windowed = (
        ticks_df
        .groupBy(
            F.window(F.col("event_time"), "5 minutes").alias("window"),
            F.col("ticker")
        )
        .agg(
            F.round(F.avg("price"), 4).alias("avg_price"),
            F.round(F.min("price"), 4).alias("min_price"),
            F.round(F.max("price"), 4).alias("max_price"),
            F.sum("volume").alias("total_volume"),
            F.round(
                (F.last("price") - F.first("price")) / F.first("price") * 100, 4
            ).alias("price_change_pct"),
        )
        .select(
            F.col("ticker"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "avg_price", "min_price", "max_price",
            "total_volume", "price_change_pct"
        )
    )

    def write_batch(batch_df, batch_id):
        if batch_df.count() == 0:
            return
        (
            batch_df.write
            .format("org.apache.spark.sql.cassandra")
            .mode("append")
            .options(table="aggregated_stats", keyspace=keyspace)
            .save()
        )
        logger.info(f"[aggregated_stats] batch {batch_id}: wrote {batch_df.count()} windows")

    return (
        windowed.writeStream
        .foreachBatch(write_batch)
        .option("checkpointLocation", CHECKPOINT_DIR + "/aggregated_stats")
        .outputMode("update")
        .start()
    )


def run() -> None:
    """Main streaming flow: read from Kafka, parse, write to Cassandra."""
    logger.info("Starting Spark Structured Streaming consumer...")
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    raw_stream = read_kafka_stream(spark)
    ticks_df   = parse_ticks(raw_stream)

    # Launch both write streams in parallel
    raw_query   = write_raw_ticks(ticks_df, CASSANDRA_KEYSPACE)
    agg_query   = write_aggregated_stats(ticks_df, CASSANDRA_KEYSPACE)

    logger.info("Streaming queries running. Waiting for data...")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    run()
