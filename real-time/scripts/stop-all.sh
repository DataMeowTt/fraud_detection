#!/bin/bash
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(dirname "$SCRIPT_DIR")"

fail() { echo "  ERROR: $1"; exit 1; }

echo "=== [1/2] Truncate ClickHouse ==="
docker exec clickhouse-server clickhouse-client \
    --query "TRUNCATE TABLE fraud_detection.transactions" \
    || fail "truncate transactions failed"
docker exec clickhouse-server clickhouse-client \
    --query "TRUNCATE TABLE fraud_detection.ground_true_transactions" \
    || fail "truncate ground_true_transactions failed"
docker exec clickhouse-server clickhouse-client \
    --query "TRUNCATE TABLE IF EXISTS fraud_detection.dlq_records" \
    || fail "truncate dlq_records failed"
echo "  Done"

echo "=== [2/2] Stop infrastructure ==="
(cd "$REPO_ROOT/infra" && docker compose down) || fail "docker compose down failed"
echo "  Done"

echo ""
echo "Stop complete."
