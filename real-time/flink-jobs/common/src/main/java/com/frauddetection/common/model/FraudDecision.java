package com.frauddetection.common.model;

import java.io.Serializable;

public class FraudDecision implements Serializable {

    public String txId;
    public String sourceAccountId;
    public String targetAccountId;
    public long   amount;
    public DecisionStatus status;

    public String ruleName;    // set by Rules Engine, null if no rule hit
    public String cepPattern;  // set by CEP Engine,   null if no pattern hit
    public Float  mlScore;     // set by ML Engine,    null if not scored
    public float[] features;   // the ML feature vector (FeatureExtractor.FEATURE_NAMES order, NaN = missing), null if not scored

    public String eventTime;   // tx.eventTimestamp: when the transaction happened (simulated clock)
    public String producedAt;
    public String kafkaAt;     // tx.kafkaAt: when the broker appended it (null if unknown)
    public String decidedAt;

    public boolean warmup;     // tx.warmup: dropped before the ClickHouse sink

    public FraudDecision() {}

    public FraudDecision(Transaction tx, DecisionStatus status, String ruleName) {
        this.txId            = tx.txId;
        this.sourceAccountId = tx.sourceAccountId();
        this.targetAccountId = tx.targetAccountId();
        this.amount          = tx.amount;
        this.eventTime       = tx.eventTimestamp;
        this.warmup          = tx.warmup;
        this.producedAt      = tx.producedAt;
        this.kafkaAt         = tx.kafkaAt;
        this.status          = status;
        this.ruleName        = ruleName;
        this.decidedAt       = java.time.Instant.now().toString();
    }
}
