package com.frauddetection.common.model;

import java.io.Serializable;

public class FraudDecision implements Serializable {

    public String txId;
    public String sourceAccountId;
    public String targetAccountId;
    public long   amount;
    public DecisionStatus status;

    public String ruleName;    // set by Rules Engine,  null if no rule hit
    public String cepPattern;  // set by CEP Engine,    null if no pattern hit  (TODO)
    public Float  mlScore;     // set by ML Engine,     null if not scored      (TODO)

    public String eventTime;   // tx.simulationTimestamp: when the transaction happened (simulated clock)
    public String producedAt;
    public String decidedAt;

    public FraudDecision() {}

    public FraudDecision(Transaction tx, DecisionStatus status, String ruleName) {
        this.txId            = tx.txId;
        this.sourceAccountId = tx.sourceAccountId;
        this.targetAccountId = tx.targetAccountId;
        this.amount          = tx.amount;
        this.eventTime       = tx.simulationTimestamp;
        this.producedAt      = tx.producedAt;
        this.status          = status;
        this.ruleName        = ruleName;
        this.decidedAt       = java.time.Instant.now().toString();
    }
}
