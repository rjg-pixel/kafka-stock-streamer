"""
test_spark_consumer.py
----------------------
Unit tests for the PySpark streaming consumer logic.
Uses a local SparkSession — no Kafka or Cassandra connection needed.
"""

import pytest
from pathlib import Path
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).parent.parent / "consumer"))

from spark_consumer import parse_ticks, TICK_SCHEMA


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder
        .appName("TestKafkaStockStreamer")
        .master("local[1]")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def sample_kafka_df(spark):
    """
    Simulate a Kafka-style DataFrame where 'value' is a JSON string.
    This is what PySpark sees after reading from the Kafka source.
    """
    import json
    rows = [
        (json.dumps({"ticker": "AAPL",  "price": 222.41, "volume": 1842300, "timestamp": "2024-11-01T14:32:00+00:00", "currency": "USD"}),),
        (json.dumps({"ticker": "GOOGL", "price": 175.83, "volume": 923100,  "timestamp": "2024-11-01T14:32:00+00:00", "currency": "USD"}),),
        (json.dumps({"ticker": "MSFT",  "price": 415.20, "volume": 654200,  "timestamp": "2024-11-01T14:32:00+00:00", "currency": "USD"}),),
        (json.dumps({"ticker": None,    "price": 100.0,  "volume": 100,     "timestamp": "2024-11-01T14:32:00+00:00", "currency": "USD"}),),  # null ticker
        (json.dumps({"ticker": "TSLA",  "price": None,   "volume": 200000,  "timestamp": "2024-11-01T14:32:00+00:00", "currency": "USD"}),),  # null price
    ]
    return spark.createDataFrame(rows, ["value"])


class TestParseTicks:

    def test_returns_correct_number_of_valid_rows(self, sample_kafka_df):
        result = parse_ticks(sample_kafka_df)
        assert result.count() == 3  # 2 invalid rows (null ticker, null price) filtered out

    def test_filters_null_prices(self, sample_kafka_df):
        result = parse_ticks(sample_kafka_df)
        for row in result.collect():
            assert row["price"] is not None

    def test_filters_null_tickers(self, sample_kafka_df):
        result = parse_ticks(sample_kafka_df)
        for row in result.collect():
            assert row["ticker"] is not None

    def test_event_time_column_exists(self, sample_kafka_df):
        result = parse_ticks(sample_kafka_df)
        assert "event_time" in result.columns

    def test_ticker_values_are_correct(self, sample_kafka_df):
        result = parse_ticks(sample_kafka_df)
        tickers = sorted([row["ticker"] for row in result.collect()])
        assert tickers == ["AAPL", "GOOGL", "MSFT"]

    def test_prices_are_correct(self, sample_kafka_df):
        result = parse_ticks(sample_kafka_df)
        prices = {row["ticker"]: row["price"] for row in result.collect()}
        assert prices["AAPL"] == 222.41
        assert prices["GOOGL"] == 175.83
        assert prices["MSFT"] == 415.20

    def test_volumes_are_integers(self, sample_kafka_df):
        result = parse_ticks(sample_kafka_df)
        for row in result.collect():
            assert isinstance(row["volume"], int)

    def test_malformed_json_is_dropped(self, spark):
        bad_df = spark.createDataFrame([("not valid json",), ("{broken}",)], ["value"])
        result = parse_ticks(bad_df)
        assert result.count() == 0
