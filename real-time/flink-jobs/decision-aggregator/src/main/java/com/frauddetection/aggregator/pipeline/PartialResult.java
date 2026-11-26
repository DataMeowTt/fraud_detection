package com.frauddetection.aggregator.pipeline;

import com.frauddetection.common.model.FraudDecision;
import com.frauddetection.common.model.Transaction;

import java.io.Serializable;

/** What {@link KeyedStage} found for one copy of a transaction; {@link DecisionMerger} joins the two by txId. */
public class PartialResult implements Serializable {

    public String txId;
    public KeyedTx.KeyType keyType;

    // SOURCE part: the transaction, the Rules / CEP decision (null if both passed), else the ML features
    public Transaction tx;
    public FraudDecision decision;
    public float[] features;

    // TARGET part: null if it could not be computed
    public Integer targetReceiving3h;

    public PartialResult() {}

    static PartialResult source(Transaction tx, FraudDecision decision, float[] features) {
        PartialResult p = new PartialResult();
        p.txId = tx.txId;
        p.keyType = KeyedTx.KeyType.SOURCE;
        p.tx = tx;
        p.decision = decision;
        p.features = features;
        return p;
    }

    static PartialResult target(String txId, Integer targetReceiving3h) {
        PartialResult p = new PartialResult();
        p.txId = txId;
        p.keyType = KeyedTx.KeyType.TARGET;
        p.targetReceiving3h = targetReceiving3h;
        return p;
    }
}
