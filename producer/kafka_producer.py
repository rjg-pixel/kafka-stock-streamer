"""
kafka_producer.py
-----------------
Fetches stock price ticks on a configurable interval and publishes
each tick as a JSON message to a Kafka topic.

Each message key is the ticker symbol; the value is the full tick dict.

Usage:
    python producer/kafka_producer.py
"""

import os
import json
import time
import logging
from datetime import datetime

from kafka import KafkaProducer
from kafka.errors import KafkaError
from dotenv import load_dotenv

from fetcher import fetch_all

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)

KAFKA_BROKER       = os.getenv("KAFKA_BROKER", "localhost:9092")
KAFKA_TOPIC        = os.getenv("KAFKA_TOPIC", "stock-prices")
FETCH_INTERVAL     = int(os.getenv("FETCH_INTERVAL_SECONDS", "60"))
TICKERS            = [t.strip() for t in os.getenv("TICKERS", "AAPL,GOOGL,MSFT").split(",")]


def build_producer() -> KafkaProducer:
    """Create and return a KafkaProducer with JSON serialisation."""
    return KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",           # Wait for all replicas to acknowledge
        retries=3,
        linger_ms=5,          # Small batching delay for efficiency
    )


def on_send_success(record_metadata) -> None:
    logger.debug(
        f"Delivered to {record_metadata.topic} "
        f"[partition {record_metadata.partition}] "
        f"offset {record_metadata.offset}"
    )


def on_send_error(exc) -> None:
    logger.error(f"Failed to deliver message: {exc}")


def publish_ticks(producer: KafkaProducer, ticks: list[dict]) -> None:
    """Publish a list of price ticks to the Kafka topic."""
    for tick in ticks:
        producer.send(
            KAFKA_TOPIC,
            key=tick["ticker"],
            value=tick,
        ).add_callback(on_send_success).add_errback(on_send_error)
    producer.flush()
    logger.info(f"Published {len(ticks)} ticks to topic '{KAFKA_TOPIC}'")


def run() -> None:
    """Main loop: fetch and publish price ticks every FETCH_INTERVAL seconds."""
    logger.info(f"Starting producer — tickers: {TICKERS}")
    logger.info(f"Kafka broker: {KAFKA_BROKER} | Topic: {KAFKA_TOPIC} | Interval: {FETCH_INTERVAL}s")

    producer = build_producer()

    try:
        while True:
            logger.info(f"--- Fetching prices at {datetime.utcnow().strftime('%H:%M:%S')} UTC ---")
            ticks = fetch_all(TICKERS)
            if ticks:
                publish_ticks(producer, ticks)
            else:
                logger.warning("No ticks fetched this round — skipping publish.")
            time.sleep(FETCH_INTERVAL)

    except KeyboardInterrupt:
        logger.info("Producer stopped by user.")
    finally:
        producer.close()
        logger.info("Kafka producer closed.")


if __name__ == "__main__":
    run()
