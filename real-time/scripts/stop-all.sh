#!/bin/bash
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(dirname "$SCRIPT_DIR")"

fail() { echo "  ERROR: $1"; exit 1; }

echo "=== [1/2] Truncate ClickHouse ==="
docker exec clickhouse-server clickhouse-client \
    --query "TRUNCATE TABLE fraud_detection.decision_transactions" \
    || fail "truncate decision_transactions failed"
docker exec clickhouse-server clickhouse-client \
    --query "TRUNCATE TABLE fraud_detection.raw_transactions" \
    || fail "truncate raw_transactions failed"
docker exec clickhouse-server clickhouse-client \
    --query "TRUNCATE TABLE IF EXISTS fraud_detection.dlq_records" \
    || fail "truncate dlq_records failed"
docker exec clickhouse-server clickhouse-client \
    --query "TRUNCATE TABLE IF EXISTS fraud_detection.enriched_transactions" \
    || fail "truncate enriched_transactions failed"
echo "  Done"

echo "=== [2/2] Stop infrastructure ==="
(cd "$REPO_ROOT/infra" && docker compose down) || fail "docker compose down failed"
echo "  Done"

echo ""
echo "Stop complete."
