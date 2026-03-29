# Binance Real-Time Cryptocurrency Streaming Pipeline

A real-time financial data pipeline that continuously monitors live cryptocurrency prices from Binance, detects significant price movements, and instantly triggers alerts. The system is designed to process high-frequency trade data with low latency and high reliability.

## What Does This Project Do?

- Connects to Binance's live data stream and captures every trade for BTC, ETH, SOL, and BNB
- Streams trade data through a distributed message queue (Apache Kafka)
- Monitors price changes in real time and sends an alert whenever a significant movement is detected
- Automatically reconnects if the connection drops, ensuring continuous data flow

## Example Alert Output

```
╔══════════════════════════════════════════╗
║           🚨 PRICE ALERT 🚨             ║
╠══════════════════════════════════════════╣
║  Coin     : BTCUSDT                      ║
║  Direction: 🚀 UP                        ║
║  Baseline : $65,000.0000                 ║
║  Current  : $65,200.0000                 ║
║  Change   : %0.31                        ║
║  Time     : 2025-03-29 14:23:01          ║
╚══════════════════════════════════════════╝
```

## Architecture

```
Binance WebSocket API  →  Python Producer  →  Kafka Cluster (3 Brokers)  →  Price Alert Consumer
```

## Tech Stack

- Python (aiokafka, websockets, asyncio)
- Apache Kafka (KRaft mode, 3-broker cluster)
- Docker & Docker Compose

## Project Structure

```
binance-kafka-streaming-pipeline/
├── config/
│   ├── kafka1/server.properties
│   ├── kafka2/server.properties
│   └── kafka3/server.properties
├── producer/
│   └── binance_producer.py
├── consumer/
│   └── price_alert_consumer.py
├── docker-compose.yaml
└── README.md
```

## Setup

### Requirements

- Docker & Docker Compose
- Python 3.10+

### Installation

1. Clone the repository

```bash
git clone https://github.com/iecetitiz/binance-kafka-streaming-pipeline.git
cd binance-kafka-streaming-pipeline
```

2. Install Python dependencies

```bash
pip install aiokafka websockets
```

3. Create a config.py file in the root directory

```python
BOOTSTRAP_SERVERS = 'localhost:9092,localhost:9292,localhost:9392'
TOPIC = 'crypto-trades'
COINS = ['btcusdt', 'ethusdt', 'solusdt', 'bnbusdt']
GROUP_ID = 'price-alert-v6'
ALERT_THRESHOLD = 0.00001  # 0.001%
```

### Running the Pipeline

1. Start the Kafka cluster

```bash
docker-compose up -d
```

2. Start the producer (in one terminal)

```bash
python producer/binance_producer.py
```

3. Start the consumer (in a separate terminal)

```bash
python consumer/price_alert_consumer.py
```
## Roadmap

The project is currently in active development. The alert consumer is fully functional as of now. Planned next steps include:

- Persisting trade data and alerts to a database or cloud storage (AWS S3 / Delta Lake)
- Adding a Spark Structured Streaming layer for aggregations and analytics
- Building a monitoring dashboard to visualize price trends in real time