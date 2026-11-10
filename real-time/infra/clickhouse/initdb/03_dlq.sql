-- Every DLQ record, for the Grafana "Fraud Detection — DLQ" dashboard. The Kafka DLQ topics stay the
-- source of truth for replay; this table is a copy written directly by its producers:
--   transactions-dlq / rules-updates-dlq  <- Flink DecisionAggregatorJob (DlqClickHouseSink)
--   transactions-dlq-parked               <- services/dlq-tool (park)
-- Not fed by a Kafka engine table: ClickHouse's bundled librdkafka can't consume from the Kafka 4.x brokers
-- ("Required feature not supported by broker").
CREATE TABLE IF NOT EXISTS fraud_detection.dlq_records
(
    dlq_topic      LowCardinality(String),   -- transactions-dlq | rules-updates-dlq | transactions-dlq-parked
    source_topic   LowCardinality(String),
    `partition`    Int32,                    -- -1 for PROCESS-stage records
    `offset`       Int64,
    stage          LowCardinality(String),   -- DESERIALIZE | PROCESS
    error_type     LowCardinality(String),   -- INVALID_JSON | SCHEMA_VIOLATION | MAPPING_ERROR | PROCESSING_ERROR
    error_message  String,
    tx_id          Nullable(String),
    attempt        UInt16,
    raw_payload    String,
    failed_at      DateTime64(3, 'UTC')
)
ENGINE = MergeTree()
ORDER BY (failed_at, dlq_topic);
