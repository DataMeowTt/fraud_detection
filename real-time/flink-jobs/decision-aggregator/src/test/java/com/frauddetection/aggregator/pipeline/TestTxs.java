package com.frauddetection.aggregator.pipeline;

import com.frauddetection.common.model.DecisionStatus;
import com.frauddetection.common.model.Transaction;
import com.frauddetection.ml.scorer.FraudScorer;

import java.time.Instant;

final class TestTxs {

    static final Instant BASE = Instant.parse("2026-01-01T02:00:00Z");

    private TestTxs() {}

    static Transaction tx(String txId, String source, String target, long amount, long secondsAfterBase) {
        Transaction t = new Transaction();
        t.txId = txId;
        t.eventTimestamp = BASE.plusSeconds(secondsAfterBase).toString();
        t.amount = amount;
        t.txnType = "TRANSFER";
        t.channel = "MOBILE";
        t.counterpartyType = "P2P";
        t.sourceAccount = new Transaction.SourceAccount();
        t.sourceAccount.sourceAccountId = source;
        t.sourceAccount.cardType = "Debit";
        t.targetAccount = new Transaction.TargetAccount();
        t.targetAccount.targetAccountId = target;
        t.gpsLat = 21.0285;
        t.gpsLon = 105.8542;
        t.ipPrefix = "14.232.208";
        t.behavior = new Transaction.Behavior();
        t.behavior.sessionDuration = 40.0;
        return t;
    }

    // scores 0 (APPROVED) and keeps the last batch it saw, to check the features the merger built
    static class StubScorer extends FraudScorer {
        static volatile float[][] lastBatch;

        @Override
        public float[] scoreBatch(float[][] featuresBatch) {
            lastBatch = featuresBatch;
            return new float[featuresBatch.length];
        }

        @Override
        public DecisionStatus decide(float score) {
            return DecisionStatus.APPROVED;
        }
    }

    static class StubMerger extends DecisionMerger {
        @Override
        FraudScorer openScorer() {
            return new StubScorer();
        }
    }
}
