#!/usr/bin/env bash
# Creates the Kafka topics from docs/design.md. Safe to run twice (--if-not-exists).
# Note: --if-not-exists does not change the settings of a topic that already exists.
set -euo pipefail
cd "$(dirname "$0")/.."

COMPOSE=(docker compose -f deploy/compose.yaml)
KT=/opt/kafka/bin/kafka-topics.sh
H48=$((48 * 3600 * 1000))      # 172800000 ms
D7=$((7 * 24 * 3600 * 1000))   # 604800000 ms

create() { # name partitions retention_ms
  "${COMPOSE[@]}" exec -T kafka "$KT" --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic "$1" --partitions "$2" --replication-factor 1 \
    --config "retention.ms=$3"
}

create positions.v1 6 "$H48"
create alerts.v1    3 "$D7"
create positions.dlq 1 "$D7"   # not in the design; 1 partition, 7 days (see docs/progress.md)
echo "Topics ready."
