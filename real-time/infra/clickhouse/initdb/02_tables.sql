-- Account pool, seeded by transaction-generator (repo root): python -m src.generator.pool
-- account_age is in days at the simulation start date.
CREATE TABLE IF NOT EXISTS fraud_detection.accounts
(
    account_id         String,
    avg_amount_24h     UInt64,
    avg_amount_7d      UInt64,
    avg_amount_30d     UInt64,

    home_lat           Float64,
    home_lon           Float64,
    home_ip_prefix     String,

    account_age        UInt32,
    persona            Enum8('STUDENT' = 1, 'EMPLOYEE' = 2, 'MERCHANT' = 3, 'RETIREE' = 4),
    kyc_level          Enum8('BASIC' = 1, 'BIOMETRIC_VERIFIED' = 2),
    kyc_status         Enum8('VERIFIED' = 1, 'PENDING' = 2, 'EXPIRED' = 3),

    -- accounts this one transfers to regularly
    familiar_account   Array(String)
)
ENGINE = ReplacingMergeTree()
ORDER BY account_id;

CREATE TABLE IF NOT EXISTS fraud_detection.decision_transactions
(
    tx_id             String,
    source_account_id String,
    target_account_id String,

    amount            Decimal(18, 2),

    rule_hit          Nullable(String),
    cep_pattern       Nullable(String),
    ml_score          Nullable(Float32),

    event_time        DateTime64(3, 'UTC'),
    produced_at       DateTime64(6, 'UTC'),
    decided_at        DateTime64(6, 'UTC'),

    decision          Enum8('APPROVED' = 1, 'ALERT' = 2, 'BLOCK' = 3),

    -- broker append time (LogAppendTime): latency = (kafka_at - produced_at) + (decided_at - kafka_at)
    kafka_at          Nullable(DateTime64(3, 'UTC'))
)
ENGINE = ReplacingMergeTree()
ORDER BY tx_id;

-- audit log of every generated tx (normal + injected fraud) with its ground-truth label.
-- is_fraud/fraud_pattern are never published to Kafka.
CREATE TABLE IF NOT EXISTS fraud_detection.raw_transactions
(
    tx_id                   String,
    event_timestamp         DateTime64(3, 'UTC'),
    produced_at             DateTime64(6, 'UTC'),
    amount                  Decimal(18, 2),
    txn_type                LowCardinality(String),
    channel                 LowCardinality(String),

    source_account_id       String,
    card_type               LowCardinality(String),

    counterparty_type       LowCardinality(String),
    target_account_id       String,
    merchant_id             Nullable(String),
    mcc                     Nullable(String),

    is_new_device           Bool,
    is_jailbroken           Bool,
    gps_lat                 Float64,
    gps_lon                 Float64,
    ip_prefix               String,

    session_duration        Float32,
    failed_login_count      UInt8,
    failed_pin_count        UInt8,

    is_fraud                Bool    DEFAULT false,
    fraud_pattern           String  DEFAULT 'NONE'
)
ENGINE = ReplacingMergeTree()
ORDER BY (event_timestamp, tx_id);

-- ML feature vector + score of every ML-scored tx (Rules / CEP decided ones are not here), written by Flink.
-- Columns = FeatureExtractor.FEATURE_NAMES (= FEATURES in train_model.ipynb); NULL = missing (NaN for the model).
-- Join decision_transactions / raw_transactions on tx_id for the rest of the transaction.
CREATE TABLE IF NOT EXISTS fraud_detection.enriched_transactions
(
    tx_id                   String,

    tx_count_1h             Nullable(Float32),
    tx_count_3h             Nullable(Float32),
    hour_of_day             Nullable(Float32),
    is_credit               Nullable(Float32),
    is_gambling             Nullable(Float32),
    log_amount_ratio_24h    Nullable(Float32),
    log_amount_ratio_7d     Nullable(Float32),
    log_amount_ratio_30d    Nullable(Float32),
    time_since_last_tx_sec  Nullable(Float32),
    distance_from_last_km   Nullable(Float32),
    ip_changed              Nullable(Float32),
    is_new_target           Nullable(Float32),
    same_target_count_1h    Nullable(Float32),
    target_receiving_3h     Nullable(Float32),
    session_duration        Nullable(Float32),
    failed_pin_count        Nullable(Float32),
    failed_login_count      Nullable(Float32),
    persona_code            Nullable(Float32),
    is_p2p                  Nullable(Float32),
    is_jewelry              Nullable(Float32),
    retiree_merchant_ratio  Nullable(Float32),
    risky_merchant_ratio    Nullable(Float32),
    new_target_ratio        Nullable(Float32),
    credit_spend_ratio_3h   Nullable(Float32),

    ml_score                Float32
)
ENGINE = ReplacingMergeTree()
ORDER BY tx_id;
