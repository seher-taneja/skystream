#!/usr/bin/env bash
# Smoke test for the local stack: all services healthy, topics exist with the design's
# partition counts and retention. Exit code 0 = pass.
set -euo pipefail
cd "$(dirname "$0")/.."

COMPOSE=(docker compose -f deploy/compose.yaml)
KT=/opt/kafka/bin/kafka-topics.sh
fail=0
ok()  { echo "PASS  $*"; }
bad() { echo "FAIL  $*"; fail=1; }

# 1. Wait up to 120 s for every service to report healthy.
for svc in kafka redis timescaledb; do
  status=""
  for _ in $(seq 1 60); do
    cid=$("${COMPOSE[@]}" ps -q "$svc")
    [ -n "$cid" ] && status=$(docker inspect -f '{{.State.Health.Status}}' "$cid" 2>/dev/null || true)
    [ "$status" = "healthy" ] && break
    sleep 2
  done
  [ "$status" = "healthy" ] && ok "$svc healthy" || bad "$svc not healthy (status: ${status:-none})"
done

# 2. Topics: name, partitions, retention.ms
check_topic() { # name partitions retention_ms
  out=$("${COMPOSE[@]}" exec -T kafka "$KT" --bootstrap-server localhost:9092 --describe --topic "$1" 2>&1 || true)
  echo "$out" | grep -q "PartitionCount: $2" && echo "$out" | grep -q "retention.ms=$3" \
    && ok "topic $1: $2 partitions, retention.ms=$3" \
    || bad "topic $1 missing or wrong (want $2 partitions, retention.ms=$3)"
}
check_topic positions.v1  6 172800000
check_topic alerts.v1     3 604800000
check_topic positions.dlq 1 604800000

exit "$fail"
