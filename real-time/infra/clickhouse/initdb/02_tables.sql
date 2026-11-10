-- P2P transfer account pool (lat/lon, fixed device per account), seeded by
-- services/transaction-generator: python -m src.generator.account_pool
CREATE TABLE IF NOT EXISTS fraud_detection.accounts
(
    account_id         String,
    avg_amount         UInt64,

    home_lat           Float64,
    home_lon           Float64,
    home_ip_prefix     String,

    device_id          String,
    device_os_version  String,
    device_is_rooted   Bool,

    -- sender/receiver profile used for enrichment; account age = event_time - opened_at
    opened_at          Date,
    occupation         LowCardinality(String),
    segment            Enum8('RETAIL' = 1, 'SME' = 2, 'PRIORITY' = 3),
    kyc_level          Enum8('BASIC' = 1, 'BIOMETRIC_VERIFIED' = 2),
    kyc_status         Enum8('VERIFIED' = 1, 'PENDING' = 2, 'EXPIRED' = 3),
    daily_limit        UInt64,
    monthly_limit      UInt64,

    -- ground truth only, must not be used as an enrichment feature
    is_mule            Bool
)
ENGINE = ReplacingMergeTree()
ORDER BY account_id;

CREATE TABLE IF NOT EXISTS fraud_detection.account_blacklist
(
    account_id  String,
    source      Enum8('POLICE' = 1, 'INTERNAL' = 2),
    reason      LowCardinality(String),
    listed_at   DateTime('UTC')
)
ENGINE = ReplacingMergeTree()
ORDER BY account_id;

CREATE TABLE IF NOT EXISTS fraud_detection.transactions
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

    decision          Enum8('APPROVED' = 1, 'ALERT' = 2, 'BLOCK' = 3)
)
ENGINE = ReplacingMergeTree()
ORDER BY tx_id;

-- audit log of every generated tx (normal + injected fraud) with its ground-truth label.
-- is_fraud/fraud_pattern are never published to Kafka.
CREATE TABLE IF NOT EXISTS fraud_detection.ground_true_transactions
(
    tx_id                 String,
    simulation_timestamp  DateTime64(3, 'UTC'),
    produced_at           DateTime64(6, 'UTC'),
    source_account_id     String,
    target_account_id     String,
    amount                Decimal(18, 2),
    channel               String,
    payment_method        String,
    location_lat          Float64,
    location_lon          Float64,
    location_ip           String,
    device_id             String,
    device_os_version     String,
    device_is_rooted      Bool,
    pin_retry_count       UInt8,
    session_duration_sec  Float32,
    is_fraud              Bool    DEFAULT false,
    fraud_pattern         String  DEFAULT 'NONE'
)
ENGINE = ReplacingMergeTree()
ORDER BY (simulation_timestamp, tx_id);
