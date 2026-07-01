# fraud-detection-spark

## Prerequisites
- Java 11 or newer
- sbt
- Docker and Docker Compose

## Start Kafka infrastructure
```bash
docker compose -f docker/docker-compose.yml up -d
```

## Run compilation
```bash
sbt compile
```
