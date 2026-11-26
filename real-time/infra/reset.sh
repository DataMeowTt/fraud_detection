#!/bin/bash

FLINK_URL="http://localhost:8081"
JAR_PATH="../flink-jobs/decision-aggregator/target/decision-aggregator-1.0.0.jar"
KAFKA="kafka-1"
KAFKA_BIN="/opt/kafka/bin"
DLQ_TOPICS="transactions-dlq rules-updates-dlq"

fail() { echo "  ERROR: $1"; exit 1; }

echo "=== [1/6] Cancel Flink job ==="
JOB_ID=$(curl -sf "$FLINK_URL/jobs" | python3 -c "
import sys, json
jobs = json.load(sys.stdin).get('jobs', [])
running = [j['id'] for j in jobs if j['status'] == 'RUNNING']
print(running[0] if running else '')
" 2>/dev/null)
if [ -n "$JOB_ID" ]; then
    curl -sf -X PATCH "$FLINK_URL/jobs/$JOB_ID?mode=cancel" > /dev/null
    echo "  Cancelled: $JOB_ID"
    sleep 5
else
    echo "  No running job"
fi

echo "=== [2/6] Truncate ClickHouse ==="
docker exec clickhouse-server clickhouse-client \
    --query "TRUNCATE TABLE fraud_detection.decision_transactions" \
    || fail "truncate decision_transactions"
docker exec clickhouse-server clickhouse-client \
    --query "TRUNCATE TABLE fraud_detection.raw_transactions" \
    || fail "truncate raw_transactions"
docker exec clickhouse-server clickhouse-client \
    --query "TRUNCATE TABLE IF EXISTS fraud_detection.dlq_records" \
    || fail "truncate dlq_records"
docker exec clickhouse-server clickhouse-client \
    --query "TRUNCATE TABLE IF EXISTS fraud_detection.enriched_transactions" \
    || fail "truncate enriched_transactions"
echo "  Done"

echo "=== [3/6] Reset Kafka topics ==="
docker exec $KAFKA $KAFKA_BIN/kafka-topics.sh \
    --bootstrap-server $KAFKA:19092 --delete --topic transactions 2>/dev/null || true
docker exec $KAFKA $KAFKA_BIN/kafka-topics.sh \
    --bootstrap-server $KAFKA:19092 --delete --topic rules-updates 2>/dev/null || true
for DLQ in $DLQ_TOPICS; do
    docker exec $KAFKA $KAFKA_BIN/kafka-topics.sh \
        --bootstrap-server $KAFKA:19092 --delete --topic $DLQ 2>/dev/null || true
done
sleep 3
docker exec $KAFKA $KAFKA_BIN/kafka-topics.sh \
    --bootstrap-server $KAFKA:19092 \
    --create --topic transactions --partitions 6 --replication-factor 1 \
    --config min.insync.replicas=1 --config message.timestamp.type=LogAppendTime \
    || fail "create topic transactions"
docker exec $KAFKA $KAFKA_BIN/kafka-topics.sh \
    --bootstrap-server $KAFKA:19092 \
    --create --topic rules-updates --partitions 1 --replication-factor 1 \
    || fail "create topic rules-updates"
for DLQ in $DLQ_TOPICS; do
    docker exec $KAFKA $KAFKA_BIN/kafka-topics.sh \
        --bootstrap-server $KAFKA:19092 \
        --create --if-not-exists --topic $DLQ --partitions 1 --replication-factor 1 \
        || fail "create topic $DLQ"
done
echo "  Done"

echo "=== [4/6] Clear Flink checkpoints ==="
docker exec minio mc rm --recursive --force /data/flink-checkpoints/ 2>/dev/null
echo "  Done"

echo "=== [5/6] Build Flink job ==="
(cd ../flink-jobs && mvn clean package -pl decision-aggregator -am -DskipTests -q) \
    || fail "mvn build failed"
echo "  Done"

echo "=== [6/6] Submit Flink job ==="
[ -f "$JAR_PATH" ] || fail "JAR not found: $JAR_PATH"
UPLOAD=$(curl -sf -X POST "$FLINK_URL/jars/upload" \
    -H "Expect:" \
    -F "jarfile=@$JAR_PATH") || fail "upload JAR"
JAR_ID=$(echo "$UPLOAD" | python3 -c "import sys,json; print(json.load(sys.stdin)['filename'].split('/')[-1])")
curl -sf -X POST "$FLINK_URL/jars/$JAR_ID/run" \
    -H "Content-Type: application/json" \
    -d '{}' > /dev/null || fail "submit job"
echo "  Submitted: $JAR_ID"

echo ""
echo "Reset complete."
