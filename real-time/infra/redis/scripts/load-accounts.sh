#!/bin/sh
# Loads the ML account profile from ClickHouse fraud_detection.accounts into Redis (the ML layer's feature store).
#
#   account:<account_id>  (hash)  persona, familiar_account (comma-separated ids), avg_amount_24h / 7d / 30d
#   accounts:meta         (hash)  loaded_at, count
#
# Run by the redis-init container on `docker compose up`, and again after the account pool is re-seeded:
#   docker compose run --rm redis-init      (or `make redis-load` from real-time/)
# A full reload: old account:* keys are deleted first.
set -e

REDIS="redis-cli -h ${REDIS_HOST:-redis} -p ${REDIS_PORT:-6379}"
CLICKHOUSE_URL="${CLICKHOUSE_URL:-http://clickhouse:8123/}"

query() {
    wget -qO- --post-data="$1" "$CLICKHOUSE_URL"
}

echo "[Redis Init] Waiting for Redis..."
until $REDIS ping > /dev/null 2>&1; do sleep 1; done

echo "[Redis Init] Waiting for ClickHouse..."
tries=0
until query "SELECT 1" > /dev/null 2>&1; do
    tries=$((tries + 1))
    if [ "$tries" -ge 60 ]; then
        echo "[Redis Init] ClickHouse not reachable at $CLICKHOUSE_URL, nothing loaded"
        exit 1
    fi
    sleep 2
done

count=$(query "SELECT count() FROM fraud_detection.accounts FINAL" | tr -d '[:space:]')
if [ -z "$count" ] || [ "$count" = "0" ]; then
    echo "[Redis Init] fraud_detection.accounts is empty: seed the pool (transaction-generator:"
    echo "             python -m src.generator.pool), then run: docker compose run --rm redis-init"
    exit 0
fi

echo "[Redis Init] Deleting old account:* keys..."
$REDIS --scan --pattern 'account:*' | xargs -r -n 1000 $REDIS DEL > /dev/null

echo "[Redis Init] Loading $count accounts..."
query "
    SELECT concat(
        'HSET account:', account_id,
        ' persona ', toString(persona),
        ' familiar_account ', if(empty(familiar_account), '\"\"', arrayStringConcat(familiar_account, ',')),
        ' avg_amount_24h ', toString(avg_amount_24h),
        ' avg_amount_7d ', toString(avg_amount_7d),
        ' avg_amount_30d ', toString(avg_amount_30d))
    FROM fraud_detection.accounts FINAL
    FORMAT TSVRaw" | $REDIS > /dev/null

loaded=$($REDIS --scan --pattern 'account:*' | wc -l | tr -d '[:space:]')
$REDIS HSET accounts:meta loaded_at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" count "$loaded" > /dev/null
echo "[Redis Init] Done: $loaded account profiles in Redis"
[ "$loaded" = "$count" ] || { echo "[Redis Init] expected $count"; exit 1; }
