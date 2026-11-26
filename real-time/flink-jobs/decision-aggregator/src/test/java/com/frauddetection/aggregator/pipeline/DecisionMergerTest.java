package com.frauddetection.aggregator.pipeline;

import com.frauddetection.common.model.DecisionStatus;
import com.frauddetection.common.model.FraudDecision;
import com.frauddetection.common.model.Transaction;
import com.frauddetection.ml.features.FeatureExtractor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DecisionMergerTest {

    private static KeyedOneInputStreamOperatorTestHarness<String, PartialResult, FraudDecision> harness()
            throws Exception {
        KeySelector<PartialResult, String> key = p -> p.txId;
        var harness = new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(new TestTxs.StubMerger()), key, BasicTypeInfo.STRING_TYPE_INFO);
        harness.setProcessingTime(0);
        harness.open();
        return harness;
    }

    private static PartialResult mlPart(Transaction tx) {
        float[] features = new float[FeatureExtractor.NUM_FEATURES];
        features[FeatureExtractor.TARGET_RECEIVING_3H] = Float.NaN;
        return PartialResult.source(tx, null, features);
    }

    @Test
    void keyFanOut_emitsOnePrefixedCopyPerKeyType() {
        List<KeyedTx> out = new ArrayList<>();
        new KeyFanOut().flatMap(TestTxs.tx("t1", "A", "X", 1, 0), new Collector<>() {
            public void collect(KeyedTx k) { out.add(k); }
            public void close() {}
        });
        assertEquals(List.of("S|A", "T|X"), out.stream().map(k -> k.key).toList());
        assertEquals(List.of(KeyedTx.KeyType.SOURCE, KeyedTx.KeyType.TARGET),
                out.stream().map(k -> k.keyType).toList());
    }

    @Test
    void mlPath_waitsForTheTargetPart_andFillsTargetReceiving3h() throws Exception {
        var h = harness();
        Transaction tx = TestTxs.tx("t1", "A", "X", 1_000_000, 0);

        h.processElement(mlPart(tx), 0);
        h.setProcessingTime(100);
        assertTrue(h.extractOutputValues().isEmpty(), "no decision before the TARGET part");

        h.processElement(PartialResult.target("t1", 7), 0);
        h.setProcessingTime(200);  // ML batch timer
        List<FraudDecision> out = h.extractOutputValues();
        assertEquals(1, out.size());
        assertEquals(DecisionStatus.APPROVED, out.get(0).status);
        assertEquals(7f, TestTxs.StubScorer.lastBatch[0][FeatureExtractor.TARGET_RECEIVING_3H]);
        // the scored vector travels with the decision, for enriched_transactions
        assertEquals(7f, out.get(0).features[FeatureExtractor.TARGET_RECEIVING_3H]);
    }

    @Test
    void merchantPayment_keepsTargetReceiving3hMissing() throws Exception {
        var h = harness();
        Transaction tx = TestTxs.tx("t5", "A", "M", 1_000_000, 0);
        tx.counterpartyType = "P2M";

        h.processElement(mlPart(tx), 0);
        h.processElement(PartialResult.target("t5", 25), 0);
        h.setProcessingTime(100);
        assertEquals(1, h.extractOutputValues().size());
        assertTrue(Float.isNaN(TestTxs.StubScorer.lastBatch[0][FeatureExtractor.TARGET_RECEIVING_3H]));
    }

    @Test
    void ruleOrCepDecision_isEmittedOnceBothPartsArrive_inEitherOrder() throws Exception {
        var h = harness();
        Transaction tx = TestTxs.tx("t2", "A", "X", 50_000_000, 0);
        FraudDecision block = new FraudDecision(tx, DecisionStatus.BLOCK, null);
        block.cepPattern = "BRUTE_FORCE";

        h.processElement(PartialResult.target("t2", 3), 0);
        h.processElement(PartialResult.source(tx, block, null), 0);
        List<FraudDecision> out = h.extractOutputValues();
        assertEquals(1, out.size());
        assertEquals("BRUTE_FORCE", out.get(0).cepPattern);
        assertNull(out.get(0).mlScore);
        assertNull(out.get(0).features, "not ML scored -> not in enriched_transactions");
    }

    @Test
    void duplicatePart_doesNotDropTheTransaction() throws Exception {
        var h = harness();
        Transaction tx = TestTxs.tx("t3", "A", "X", 1_000_000, 0);
        h.processElement(mlPart(tx), 0);
        h.processElement(mlPart(tx), 0);  // replayed
        h.processElement(PartialResult.target("t3", 2), 0);
        h.setProcessingTime(100);
        assertEquals(1, h.extractOutputValues().size());
    }

    @Test
    void loneSourcePart_isDecidedAfterTheTimeout_withoutTargetReceiving3h() throws Exception {
        var h = harness();
        h.processElement(mlPart(TestTxs.tx("t4", "A", "X", 1_000_000, 0)), 0);
        h.setProcessingTime(DecisionMerger.JOIN_TIMEOUT_MS);
        h.setProcessingTime(DecisionMerger.JOIN_TIMEOUT_MS + 100);
        assertEquals(1, h.extractOutputValues().size());
        assertTrue(Float.isNaN(TestTxs.StubScorer.lastBatch[0][FeatureExtractor.TARGET_RECEIVING_3H]));
    }

    @Test
    void loneTargetPart_isDroppedAfterTheTimeout() throws Exception {
        var h = harness();
        h.processElement(PartialResult.target("t5", 1), 0);
        h.setProcessingTime(DecisionMerger.JOIN_TIMEOUT_MS + 100);
        assertTrue(h.extractOutputValues().isEmpty());
    }
}
