#!/usr/bin/env bash
set -euo pipefail

docker compose -f docker/docker-compose.yml exec -T kafka \
  kafka-topics --create --if-not-exists --bootstrap-server localhost:9092 --topic transactions --partitions 3 --replication-factor 1

docker compose -f docker/docker-compose.yml exec -T kafka \
  kafka-topics --create --if-not-exists --bootstrap-server localhost:9092 --topic fraud-alerts --partitions 3 --replication-factor 1
