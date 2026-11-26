#!/bin/bash
set -e

BROKER="kafka-1:19092"
REPLICATION=1  # no replicas: 3 brokers share one local Docker VM

echo "[Kafka] Creating topics..."

/opt/kafka/bin/kafka-topics.sh --bootstrap-server $BROKER --create --if-not-exists \
  --topic transactions --partitions 6 --replication-factor $REPLICATION \
  --config min.insync.replicas=1 --config message.timestamp.type=LogAppendTime
echo "[Kafka] Created: transactions (6 partitions)"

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
