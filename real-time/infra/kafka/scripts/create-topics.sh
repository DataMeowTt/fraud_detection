#!/bin/bash
set -e

BROKER="${KAFKA_BROKER:-kafka-1:19092}"
REPLICATION=1  # no replicas: a single broker (AWS stack-node), or 3 brokers sharing one local Docker VM
# 2 h: the high-volume topics would fill the stack-node's 40 GB disk during a 24 h run
SHORT_RETENTION_MS=7200000

echo "[Kafka] Creating topics..."

/opt/kafka/bin/kafka-topics.sh --bootstrap-server $BROKER --create --if-not-exists \
  --topic transactions --partitions 6 --replication-factor $REPLICATION \
  --config min.insync.replicas=1 --config message.timestamp.type=LogAppendTime \
  --config retention.ms=$SHORT_RETENTION_MS
echo "[Kafka] Created: transactions (6 partitions)"

# labelled copy of every tx (ground truth), sunk to Iceberg fraud.raw_transactions by Flink
/opt/kafka/bin/kafka-topics.sh --bootstrap-server $BROKER --create --if-not-exists \
  --topic raw-transactions --partitions 6 --replication-factor $REPLICATION \
  --config min.insync.replicas=1 --config retention.ms=$SHORT_RETENTION_MS
echo "[Kafka] Created: raw-transactions (6 partitions)"

# ALERT / BLOCK decisions (FraudAlertSink)
/opt/kafka/bin/kafka-topics.sh --bootstrap-server $BROKER --create --if-not-exists \
  --topic fraud-alerts --partitions 1 --replication-factor $REPLICATION \
  --config min.insync.replicas=1
echo "[Kafka] Created: fraud-alerts (1 partition)"

/opt/kafka/bin/kafka-topics.sh --bootstrap-server $BROKER --create --if-not-exists \
  --topic rules-updates --partitions 1 --replication-factor $REPLICATION \
  --config min.insync.replicas=1
echo "[Kafka] Created: rules-updates (1 partition)"

/opt/kafka/bin/kafka-topics.sh --bootstrap-server $BROKER --create --if-not-exists \
  --topic transactions-dlq --partitions 1 --replication-factor $REPLICATION \
  --config min.insync.replicas=1
echo "[Kafka] Created: transactions-dlq (1 partition)"

/opt/kafka/bin/kafka-topics.sh --bootstrap-server $BROKER --create --if-not-exists \
  --topic rules-updates-dlq --partitions 1 --replication-factor $REPLICATION \
  --config min.insync.replicas=1
echo "[Kafka] Created: rules-updates-dlq (1 partition)"

# no longer used: services/dlq-tool drops records instead of parking them
/opt/kafka/bin/kafka-topics.sh --bootstrap-server $BROKER --delete --if-exists \
  --topic transactions-dlq-parked
echo "[Kafka] Deleted (if present): transactions-dlq-parked"

echo "[Kafka] Done. All topics created."
