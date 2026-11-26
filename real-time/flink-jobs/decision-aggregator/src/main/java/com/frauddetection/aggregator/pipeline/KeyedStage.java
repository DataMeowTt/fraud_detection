package com.frauddetection.aggregator.pipeline;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.frauddetection.cep.processor.CepEvaluator;
import com.frauddetection.common.model.DlqRecord;
import com.frauddetection.common.model.FraudDecision;
import com.frauddetection.common.model.FraudRule;
import com.frauddetection.common.model.Transaction;
import com.frauddetection.ml.features.FeatureExtractor;
import com.frauddetection.ml.features.ReceivingWindow;
import com.frauddetection.ml.features.RedisFeatureStore;
import com.frauddetection.rules.processor.RuleEvaluator;
import com.frauddetection.rules.state.RuleStateDescriptor;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.time.Instant;
import java.util.Optional;

/**
 * Keyed by {@link KeyedTx#key}; each copy is handled by its key type:
 * <ul>
 *   <li>SOURCE ("S|account"): Rules -> CEP -> sender ML features. Every tx feeds the CEP and ML state, in the
 *       account's Kafka order.</li>
 *   <li>TARGET ("T|account"): target_receiving_3h of the receiver (P2P transfers only).</li>
 * </ul>
 * Both parts go to {@link DecisionMerger}, which makes the final decision.
 */
public class KeyedStage
        extends KeyedBroadcastProcessFunction<String, KeyedTx, FraudRule, PartialResult> {

    public static final OutputTag<DlqRecord> PROCESSING_DLQ = new OutputTag<DlqRecord>("processing-dlq") {};
    public static final String SOURCE_TOPIC = "transactions";

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private RuleEvaluator ruleEvaluator;
    private CepEvaluator cepEvaluator;
    private FeatureExtractor featureExtractor;
    private RedisFeatureStore featureStore;
    private ReceivingWindow receivingWindow;

    @Override
    public void open(Configuration parameters) throws Exception {
        ruleEvaluator = new RuleEvaluator();
        cepEvaluator = new CepEvaluator(getRuntimeContext());
        featureExtractor = new FeatureExtractor();
        featureExtractor.open(getRuntimeContext());
        featureStore = new RedisFeatureStore();
        featureStore.open();
        receivingWindow = new ReceivingWindow();
        receivingWindow.open(getRuntimeContext());
    }

    @Override
    public void close() throws Exception {
        if (featureStore != null) {
            featureStore.close();
        }
        super.close();
    }

    @Override
    public void processElement(KeyedTx in, ReadOnlyContext ctx, Collector<PartialResult> out) throws Exception {
        Transaction tx = in.tx;
        if (in.keyType == KeyedTx.KeyType.TARGET) {
            // only P2P transfers count as "received" (not the owner's own ME2ME, not merchant payments); the other
            // copies still answer (null) so DecisionMerger doesn't wait for the join timeout
            Integer count = null;
            if ("P2P".equals(tx.counterpartyType)) {
                try {
                    count = receivingWindow.countAndRecord(Instant.parse(tx.eventTimestamp).toEpochMilli());
                } catch (RuntimeException e) {
                    count = null;  // the SOURCE copy fails on the same bad data and dead-letters the tx
                }
            }
            out.collect(PartialResult.target(tx.txId, count));
            return;
        }

        Optional<FraudDecision> decision;
        float[] features = null;
        try {
            decision = evaluateRulesAndCep(tx, ctx);
            if (decision.isEmpty()) {
                features = featureExtractor.extract(tx, featureStore.profile(tx.sourceAccountId()));
            }
            // every tx feeds the ML state, also the ones Rules / CEP decided (as in training)
            featureExtractor.recordArrival(tx);
        } catch (RuntimeException e) {
            // bad data in this one tx: dead-letter it instead of failing the job
            ctx.output(PROCESSING_DLQ, toDlq(tx, e));
            return;
        }
        out.collect(PartialResult.source(tx, decision.orElse(null), features));
    }

    private Optional<FraudDecision> evaluateRulesAndCep(Transaction tx, ReadOnlyContext ctx) throws Exception {
        ReadOnlyBroadcastState<String, FraudRule> rules = ctx.getBroadcastState(RuleStateDescriptor.DESCRIPTOR);

        Optional<FraudDecision> ruleDecision = ruleEvaluator.evaluate(tx, rules.immutableEntries());
        if (ruleDecision.isPresent()) {
            return ruleDecision;
        }

        Optional<CepEvaluator.CepResult> cepResult = cepEvaluator.evaluate(tx);
        if (cepResult.isPresent()) {
            FraudDecision decision = new FraudDecision(tx, cepResult.get().status(), null);
            decision.cepPattern = cepResult.get().patternName();
            return Optional.of(decision);
        }
        return Optional.empty();
    }

    private static DlqRecord toDlq(Transaction tx, Exception e) {
        String raw;
        try {
            raw = MAPPER.writeValueAsString(tx);
        } catch (Exception serializationError) {
            raw = null;
        }
        // partition/offset are not known past the source operator
        return new DlqRecord(SOURCE_TOPIC, -1, -1, raw, DlqRecord.Stage.PROCESS,
                DlqRecord.ErrorType.PROCESSING_ERROR, e.toString(), tx.txId, tx.replayAttempt);
    }

    @Override
    public void processBroadcastElement(FraudRule rule, Context ctx, Collector<PartialResult> out) throws Exception {
        BroadcastState<String, FraudRule> state = ctx.getBroadcastState(RuleStateDescriptor.DESCRIPTOR);
        if (rule.enabled) {
            state.put(rule.ruleId, rule);
        } else {
            state.remove(rule.ruleId);
        }
    }
}
