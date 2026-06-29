#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

COMPOSE_FILE="${COMPOSE_FILE:-docker-compose.yml}"
BOOTSTRAP_SERVER="${BOOTSTRAP_SERVER:-localhost:9092}"
TOPIC="${TOPIC:-transactions.raw}"
RATE="${RATE:-20}"
DURATION="${DURATION:-60}"
DELTA_PATH="${DELTA_PATH:-/tmp/fraud_delta}"
CHECKPOINT_PATH="${CHECKPOINT_PATH:-/tmp/fraud_checkpoint}"

rm -rf "$DELTA_PATH" "$CHECKPOINT_PATH"
mkdir -p "$DELTA_PATH" "$CHECKPOINT_PATH"

docker compose -f "$COMPOSE_FILE" up -d zookeeper kafka

for _ in $(seq 1 30); do
  if docker compose -f "$COMPOSE_FILE" exec -T kafka kafka-topics --list --bootstrap-server "$BOOTSTRAP_SERVER" >/dev/null 2>&1; then
    break
  fi
  sleep 2
done

docker compose -f "$COMPOSE_FILE" exec -T kafka kafka-topics \
  --create --if-not-exists \
  --topic "$TOPIC" \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --partitions 1 --replication-factor 1 >/dev/null

python3 streaming/main_stream.py \
  --kafka-bootstrap "$BOOTSTRAP_SERVER" \
  --topic "$TOPIC" \
  --delta-path "$DELTA_PATH" \
  --checkpoint-path "$CHECKPOINT_PATH" > /tmp/fraud_stream.log 2>&1 &
STREAM_PID=$!

sleep 10
python3 kafka/producer_sim/simulate_transactions.py \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic "$TOPIC" \
  --rate "$RATE" \
  --fraud-rate 0.02 \
  --duration "$DURATION"

kill "$STREAM_PID" >/dev/null 2>&1 || true
wait "$STREAM_PID" >/dev/null 2>&1 || true

echo "Completed. Delta output written to $DELTA_PATH"
