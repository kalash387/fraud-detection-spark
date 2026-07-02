# fraud-detection-spark

Real-time fraud detection demo built with Spark Structured Streaming and Kafka.

The application:
- generates synthetic card transactions
- ingests transactions from Kafka
- applies fraud scoring logic
- writes enriched transactions and alerts to Parquet
- publishes flagged alerts back to a Kafka topic

## Architecture

```text
TransactionProducer -> Kafka topic: transactions -> Spark Structured Streaming
	-> FraudDetectionEngine
	-> Parquet sink: data/output/transactions
	-> Filter flagged rows
		 -> Parquet sink: data/output/fraud-alerts
		 -> Kafka topic: fraud-alerts
```

## Tech Stack

- Scala 2.13.12
- Apache Spark 3.5.1
- Kafka clients 3.7.0
- sbt + sbt-assembly

## Prerequisites

- Java 11+
- sbt
- Docker and Docker Compose

## Quick Start

1. Start Kafka, ZooKeeper, and Kafka UI:

```bash
docker compose -f docker/docker-compose.yml up -d
```

2. Create Kafka topics:

```bash
chmod +x scripts/create-kafka-topics.sh
./scripts/create-kafka-topics.sh
```

3. Compile:

```bash
sbt compile
```

4. Run the streaming app:

```bash
sbt run
```

5. Open Kafka UI:

```text
http://localhost:8080
```

## Useful Commands

Run tests:

```bash
sbt test
```

Create fat JAR:

```bash
sbt assembly
```

Stop infrastructure:

```bash
docker compose -f docker/docker-compose.yml down
```

Consume output alerts from Kafka:

```bash
docker compose -f docker/docker-compose.yml exec -T kafka \
	kafka-console-consumer --bootstrap-server localhost:9092 --topic fraud-alerts --from-beginning
```

## Configuration

Primary config file: `conf/application.conf`

### Kafka

- `kafka.bootstrap-servers` (default: `localhost:9092`)
- `kafka.transactions-per-second` (default: `5`)
- `kafka.topics.input` (default: `transactions`)
- `kafka.topics.output` (default: `fraud-alerts`)

### Spark

- `spark.app-name` (default: `fraud-detection-spark`)
- `spark.master` (default: `local[2]`)
- `spark.trigger-interval-seconds` (default: `5`)
- `spark.watermark-duration-minutes` (default: `10`)
- `spark.checkpoint-location` (default: `checkpoints`)
- `spark.output.transactions-path` (default: `data/output/transactions`)
- `spark.output.alerts-path` (default: `data/output/fraud-alerts`)

### Fraud Rules

- `fraud-rules.max-amount` (default: `1000.0`)
- `fraud-rules.velocity-limit` (default: `5`)
- `fraud-rules.velocity-window-seconds` (default: `60`)

## Data Model

### Input Transaction Payload (JSON)

```json
{
	"transactionId": "a8f8d954-67db-4d40-b8dc-0f33af22a4ad",
	"cardId": "CARD-42",
	"merchantId": "MERCHANT-7",
	"amount": 15200.0,
	"currency": "USD",
	"timestamp": "2026-07-01T12:00:00Z",
	"country": "US",
	"city": "New York",
	"isOnline": true
}
```

### Enriched Output Columns

The pipeline appends these fraud fields:
- `riskLevel` (`LOW`, `MEDIUM`, `HIGH`)
- `riskScore` (`0.0`, `0.6`, `0.9`)
- `triggered_rule` (`AMOUNT_THRESHOLD` or `NONE`)
- `isFlagged` (`true` when risk is not `LOW`)

## Fraud Logic

Current live pipeline behavior in `FraudDetectionEngine`:
- amount > `max-amount` -> `HIGH`, score `0.9`, flagged
- amount > `max-amount / 2` -> `MEDIUM`, score `0.6`, flagged
- otherwise -> `LOW`, score `0.0`, not flagged

Note:
- The repository includes `VelocityRule`, but it is not currently wired into the running `StreamingPipeline`.

## Output Locations

- Transactions Parquet: `data/output/transactions`
- Alerts Parquet: `data/output/fraud-alerts`
- Checkpoints: `checkpoints/transactions`, `checkpoints/alerts`, `checkpoints/alerts-kafka`

## Troubleshooting

### No new output appears after config/code changes

Structured Streaming state may be cached in checkpoints. Clear old state and rerun:

```bash
rm -rf checkpoints/*
```

### Empty partition columns in Parquet output

`ParquetSinkWriter` parses `timestamp` using format `yyyy-MM-dd HH:mm:ss`, while the synthetic producer emits ISO-8601 timestamps (for example `2026-07-01T12:00:00Z`).

If partition fields (`year`, `month`, `day`) are null, align timestamp format in either:
- producer output format, or
- sink parsing format

### Kafka topic creation fails

Ensure containers are healthy before running topic creation:

```bash
docker compose -f docker/docker-compose.yml ps
```
