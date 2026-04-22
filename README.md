# Kafka Stock Price Streamer

A real-time data streaming pipeline that fetches live stock price data, publishes it to Apache Kafka, processes it with PySpark Structured Streaming, and stores aggregated results in Apache Cassandra.

---

## Architecture

```
Yahoo Finance API (yfinance)
        │
        ▼
  Kafka Producer  ──►  Kafka Topic (stock-prices)
                               │
                               ▼
                   PySpark Structured Streaming
                   (windowed aggregations, moving averages)
                               │
                               ▼
                         Cassandra
                   (raw ticks + aggregated stats)
```

**Tech stack:** Python 3.10 · Apache Kafka · PySpark Structured Streaming · Apache Cassandra · Docker · Docker Compose

---

## What it does

- Fetches real-time stock prices every 60 seconds for a configurable list of ticker symbols (e.g. AAPL, GOOGL, MSFT)
- Publishes each price tick as a JSON message to a Kafka topic
- Consumes the stream with PySpark Structured Streaming and computes:
  - 5-minute windowed average price per ticker
  - Price change (%) since the previous tick
  - Rolling volume accumulation
- Writes raw ticks and aggregated stats to separate Cassandra tables

---

## Project structure

```
kafka-stock-streamer/
├── producer/
│   ├── fetcher.py          # Fetches stock prices from Yahoo Finance
│   └── kafka_producer.py   # Publishes price ticks to Kafka
├── consumer/
│   └── spark_consumer.py   # PySpark Structured Streaming consumer + Cassandra writer
├── cassandra/
│   └── schema.cql          # Cassandra keyspace and table definitions
├── tests/
│   ├── test_fetcher.py
│   └── test_spark_consumer.py
├── docker/
│   └── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── README.md
```

---

## Getting started

### 1. Clone the repository

```bash
git clone https://github.com/rjg-pixel/kafka-stock-streamer.git
cd kafka-stock-streamer
```

### 2. Configure tickers

Create a `.env` file in the project root:

```
TICKERS=AAPL,GOOGL,MSFT,AMZN,TSLA
KAFKA_BROKER=localhost:9092
KAFKA_TOPIC=stock-prices
CASSANDRA_HOST=localhost
CASSANDRA_PORT=9042
CASSANDRA_KEYSPACE=stock_stream
FETCH_INTERVAL_SECONDS=60
```

### 3. Run with Docker Compose

```bash
docker-compose up --build
```

This starts Zookeeper, Kafka, Cassandra, the producer, and the Spark consumer automatically.

### 4. Run manually

```bash
pip install -r requirements.txt

# Terminal 1 — start the producer
python producer/kafka_producer.py

# Terminal 2 — start the Spark consumer
python consumer/spark_consumer.py
```

### 5. Set up Cassandra schema

```bash
cqlsh localhost 9042 -f cassandra/schema.cql
```

---

## Sample Cassandra output

**Raw ticks table:**
```
ticker | timestamp           | price   | volume
-------+---------------------+---------+--------
AAPL   | 2024-11-01 14:32:00 | 222.41  | 1842300
GOOGL  | 2024-11-01 14:32:00 | 175.83  | 923100
```

**Aggregated stats table:**
```
ticker | window_start        | avg_price | price_change_pct | total_volume
-------+---------------------+-----------+------------------+-------------
AAPL   | 2024-11-01 14:30:00 | 222.15    | +0.42%           | 9821400
GOOGL  | 2024-11-01 14:30:00 | 175.61    | -0.18%           | 4312700
```

---

## Running tests

```bash
pip install pytest
pytest tests/
```

---

## Skills demonstrated

- Real-time data streaming with Apache Kafka (producer/consumer pattern)
- Stream processing with PySpark Structured Streaming (windowed aggregations)
- NoSQL time-series storage with Apache Cassandra
- Financial data ingestion via public API (yfinance)
- Containerised multi-service orchestration with Docker Compose

---

## Author

Ricardo Jordi Guerrero González · rjordig@gmail.com  
Cloudera Certified Data Engineer  
github.com/rjg-pixel
