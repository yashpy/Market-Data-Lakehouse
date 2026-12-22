#!/usr/bin/env bash
# Kafka -> Go consumer -> DuckDB -> recommendations -> Redis -> JWT API, then a load test.
# Needs Redis and Kafka running (docker compose up -d kafka redis). Without Docker, set
# DEV_KAFKA=1 to use the in-memory broker.
#
#   TICKS=1000000 RATE=2000 DURATION=30s scripts/e2e.sh
set -euo pipefail
cd "$(dirname "$0")/.."

export JWT_SECRET="${JWT_SECRET:-local-dev-secret-local-dev-secret}"
export REDIS_URL="${REDIS_URL:-redis://localhost:6379}"
export KAFKA_BROKERS="${KAFKA_BROKERS:-localhost:9092}"
# A fresh topic per run keeps the expected counts exact.
export KAFKA_TOPIC="ticks-$(date +%s)" KAFKA_GROUP="e2e-$(date +%s)"
LANDING_DIR="$(mktemp -d)"; export LANDING_DIR
pids=()
trap 'kill "${pids[@]}" 2>/dev/null || true; rm -rf "$LANDING_DIR"' EXIT

mkdir -p bin
(cd services && go build -o ../bin/ ./cmd/...)

if [[ -n "${DEV_KAFKA:-}" ]]; then
  bin/devkafka & pids+=($!)
  sleep 1
fi

echo "== produce"
out="$(bin/producer -ticks "${TICKS:-100000}")"; echo "$out"
unique="$(sed -E 's/.*unique=([0-9]+).*/\1/' <<<"$out")"

echo "== ingest"
bin/ingest -idle-exit 5s 2>/dev/null

echo "== build and publish"
"${PYTHON:-python}" -m lakehouse.publish --landing "$LANDING_DIR" --redis "$REDIS_URL" --expect-ticks "$unique"

echo "== serve"
bin/api & pids+=($!)
for _ in $(seq 50); do curl -fs localhost:8080/readyz >/dev/null && break; sleep 0.1; done
curl -fsS -H "Authorization: Bearer $(bin/token u-42)" "localhost:8080/v1/recommendations?limit=3"
[[ "$(curl -s -o /dev/null -w '%{http_code}' localhost:8080/v1/recommendations)" == 401 ]]

echo "== load test"
bin/loadtest -rate "${RATE:-1000}" -duration "${DURATION:-15s}" ${MAX_P99:+-max-p99 "$MAX_P99"}
echo "OK"
