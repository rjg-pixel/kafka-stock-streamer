-- schema.cql
-- Cassandra keyspace and table definitions for the stock streaming pipeline.
-- Run with: cqlsh localhost 9042 -f cassandra/schema.cql

-- ── KEYSPACE ──────────────────────────────────────────────────────────────────
CREATE KEYSPACE IF NOT EXISTS stock_stream
WITH replication = {
    'class': 'SimpleStrategy',
    'replication_factor': 1
};

USE stock_stream;

-- ── RAW TICKS ─────────────────────────────────────────────────────────────────
-- Stores every individual price tick received from Kafka.
-- Partition key: ticker (groups all ticks for a stock together)
-- Clustering key: event_time DESC (most recent ticks first)
CREATE TABLE IF NOT EXISTS raw_ticks (
    ticker      TEXT,
    event_time  TIMESTAMP,
    price       DOUBLE,
    volume      BIGINT,
    currency    TEXT,
    PRIMARY KEY (ticker, event_time)
) WITH CLUSTERING ORDER BY (event_time DESC)
  AND default_time_to_live = 604800;  -- auto-expire after 7 days

-- ── AGGREGATED STATS ──────────────────────────────────────────────────────────
-- Stores 5-minute windowed aggregations computed by PySpark Structured Streaming.
-- Partition key: ticker
-- Clustering key: window_start DESC (most recent windows first)
CREATE TABLE IF NOT EXISTS aggregated_stats (
    ticker            TEXT,
    window_start      TIMESTAMP,
    window_end        TIMESTAMP,
    avg_price         DOUBLE,
    min_price         DOUBLE,
    max_price         DOUBLE,
    total_volume      BIGINT,
    price_change_pct  DOUBLE,
    PRIMARY KEY (ticker, window_start)
) WITH CLUSTERING ORDER BY (window_start DESC)
  AND default_time_to_live = 2592000;  -- auto-expire after 30 days
