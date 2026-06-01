# fraud-stream-lab

A real-time fraud detection pipeline built with Apache Kafka and PySpark Structured Streaming. Transactions from a Kaggle credit card dataset are replayed as a live stream, aggregated in tumbling windows, and suspicious activity is written to a PostgreSQL database.

Built as a learning project to understand streaming fundamentals — not a production system.

---

## What it does

The producer reads a CSV of 1.3 million credit card transactions and replays them into a Kafka topic, simulating a real-time transaction feed. The consumer reads from Kafka, computes total spend per card per 10-minute window, and flags any window where spend exceeds $1000 as suspicious. Fraud alerts are written to PostgreSQL.

---

## Why this architecture

Most fraud detection tutorials use batch processing — read a file, run rules, output results. That works for historical analysis but fails for real-time detection. By the time a batch job runs, the fraudulent transaction has already gone through.

This pipeline uses event-driven streaming instead. Every transaction is processed as it arrives. The windowed aggregation means you can catch patterns — a card spending $1200 across three transactions in ten minutes — not just individual large transactions.

Kafka sits in the middle as a durable buffer. If the consumer crashes, no messages are lost. It resumes from its last checkpoint. This decouples the producer and consumer completely — they can fail, restart, and scale independently.

PySpark Structured Streaming handles the stateful aggregation. Maintaining running sums per card per window requires state management that would be complex to build manually. Spark handles late data through watermarking, ensuring windows close cleanly and memory doesn't grow unbounded.

PostgreSQL as the sink gives you a queryable store of fraud alerts. You can connect a BI tool, run SQL queries, or build an alerting layer on top.

---

## Stack

- Apache Kafka 7.4.0 (Confluent)
- Apache Zookeeper 7.4.0 (Confluent)
- PySpark 3.5.6
- PostgreSQL 17
- Python 3.11
- Docker

---

## Dataset

Kaggle — Credit Card Transactions Fraud Detection Dataset by kartik2112

https://www.kaggle.com/datasets/kartik2112/fraud-detection

Download `fraudTrain.csv` and place it in the `data/` directory. This file is gitignored and not included in the repo.

---

## Project structure

```
fraud-stream-lab/
├── docker/
│   ├── docker-compose.yml      # Kafka, Zookeeper, PostgreSQL
│   └── init.sql                # Creates fraud_alerts table
├── producer/
│   ├── producer.py             # Replays CSV as Kafka stream
│   └── requirements.txt
├── consumer/
│   ├── consumer.py             # PySpark streaming consumer
│   └── requirements.txt
├── data/                       # Place fraudTrain.csv here (gitignored)
├── checkpoints/                # Spark checkpoints (gitignored)
└── .gitignore
```

---

## How to run

### Prerequisites

- Docker and Docker Compose
- Python 3.11
- Java 11

### 1. Start infrastructure

```bash
cd docker
docker compose up -d
```

This starts Kafka, Zookeeper, and PostgreSQL. The `fraud_alerts` table is created automatically via `init.sql`.

### 2. Install dependencies

```bash
pip install -r producer/requirements.txt
pip install -r consumer/requirements.txt
```

### 3. Start the consumer

```bash
python consumer/consumer.py
```

On first run, Spark downloads the Kafka and PostgreSQL JARs. This takes about a minute.

### 4. Start the producer

In a separate terminal:

```bash
python producer/producer.py
```

The producer replays transactions at 1000x speed. You will see fraud alerts being written to PostgreSQL within a few minutes.

### 5. Query results

```bash
docker exec -it fraud-postgres psql -U fraud_user -d frauddb -c "SELECT * FROM fraud_alerts ORDER BY window_start;"
```

---

## Fraud detection rule

A card is flagged as suspicious if its total spend in any 10-minute window exceeds $1000.

This is a simple threshold rule intentionally. The goal of this project was to learn streaming infrastructure, not build a sophisticated fraud model.

---

## Kafka configuration

Two listeners are configured — one for internal container-to-container communication and one for external access from the host machine.

```
INTERNAL: kafka:29092   (used by containers)
EXTERNAL: localhost:9092 (used by producer and consumer on host)
```

---

## Checkpointing

Spark writes checkpoint data to `./checkpoints/alerts`. This stores Kafka offsets and aggregation state. If the consumer is stopped and restarted, it resumes from the last committed offset without reprocessing old data.

To reset and reprocess from the beginning, delete the checkpoints directory and set `startingOffsets` to `earliest` in the consumer.

---

## Known limitations

- Console logging instead of structured logs
- Single fraud rule — threshold only
- No deduplication on the PostgreSQL sink
- Local only — no cloud deployment
- SPEED_FACTOR is hardcoded, not configurable at runtime