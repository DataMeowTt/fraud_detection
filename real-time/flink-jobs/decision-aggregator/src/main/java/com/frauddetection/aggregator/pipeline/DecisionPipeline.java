package com.frauddetection.aggregator.pipeline;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.frauddetection.cep.processor.CepEvaluator;
import com.frauddetection.common.model.DecisionStatus;
import com.frauddetection.common.model.DlqRecord;
import com.frauddetection.common.model.FraudDecision;
import com.frauddetection.common.model.FraudRule;
import com.frauddetection.common.model.Transaction;
import com.frauddetection.ml.features.FeatureExtractor;
import com.frauddetection.ml.scorer.FraudScorer;
import com.frauddetection.rules.processor.RuleEvaluator;
import com.frauddetection.rules.state.RuleStateDescriptor;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * transaction -> Rules Engine -> BLOCK? -> output
 * Rules PASS -> CEP Engine -> BLOCK/ALERT? -> output
 * CEP PASS -> ML Engine -> ALERT/APPROVED -> output
 *
 * ML stage temporarily disabled: CEP PASS -> APPROVED. Uncomment the "ML disabled" blocks to restore it.
 */
public class DecisionPipeline
        extends KeyedBroadcastProcessFunction<String, Transaction, FraudRule, FraudDecision> {

    public static final OutputTag<DlqRecord> PROCESSING_DLQ = new OutputTag<DlqRecord>("processing-dlq") {};
    public static final String SOURCE_TOPIC = "transactions";

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final int MAX_BATCH_SIZE = 1024;
    private static final long MAX_WAIT_MS = 30;

    private static class PendingScore {
        final Transaction tx;
        final float[] features;
        Float score;

        PendingScore(Transaction tx, float[] features) {
            this.tx = tx;
            this.features = features;
        }
    }

    private RuleEvaluator ruleEvaluator;
    private CepEvaluator cepEvaluator;
    private FeatureExtractor featureExtractor;
    private FraudScorer fraudScorer;
    private transient List<PendingScore> pendingBatch;

    @Override
    public void open(Configuration parameters) throws Exception {
        ruleEvaluator = new RuleEvaluator();
        cepEvaluator = new CepEvaluator(getRuntimeContext());
        // ML disabled: skips loading the model from MinIO
        // featureExtractor = new FeatureExtractor();
        // featureExtractor.open(getRuntimeContext());
        // fraudScorer = new FraudScorer();
        // fraudScorer.open();
        pendingBatch = new ArrayList<>();
    }

    @Override
    public void processElement(Transaction tx, ReadOnlyContext ctx, Collector<FraudDecision> out) throws Exception {

        Optional<FraudDecision> ruleOrCepDecision;
        try {
            ruleOrCepDecision = evaluateRulesAndCep(tx, ctx);
        } catch (RuntimeException e) {
            // bad data in this one tx: dead-letter it instead of failing the job. out.collect() stays outside the
            // try so sink/infra failures (chained into this operator) still fail the job and get retried.
            ctx.output(PROCESSING_DLQ, toDlq(tx, e));
            return;
        }
        if (ruleOrCepDecision.isPresent()) {
            out.collect(ruleOrCepDecision.get());
            return;
        }

        out.collect(new FraudDecision(tx, DecisionStatus.APPROVED, null));

        // ML disabled
        // float[] features = featureExtractor.extract(tx);
        // featureExtractor.recordArrival(tx);
        // PendingScore pending = new PendingScore(tx, features);
        // pendingBatch.add(pending);
        //
        // if (pendingBatch.size() >= MAX_BATCH_SIZE) {
        //     scoreBatch();
        // }
        //
        // if (pending.score != null) {
        //     finalizeDecision(pending, out);
        // } else {
        //     ctx.timerService().registerProcessingTimeTimer(ctx.timerService().currentProcessingTime() + MAX_WAIT_MS);
        // }
    }

    private Optional<FraudDecision> evaluateRulesAndCep(Transaction tx, ReadOnlyContext ctx) throws Exception {
        ReadOnlyBroadcastState<String, FraudRule> rules = ctx.getBroadcastState(RuleStateDescriptor.DESCRIPTOR);

        Optional<FraudDecision> ruleDecision = ruleEvaluator.evaluate(tx, rules.immutableEntries());
        if (ruleDecision.isPresent()) {
            // featureExtractor.update(tx, false);  // ML disabled
            return ruleDecision;
        }

        Optional<CepEvaluator.CepResult> cepResult = cepEvaluator.evaluate(tx);
        if (cepResult.isPresent()) {
            // featureExtractor.update(tx, false);  // ML disabled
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
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<FraudDecision> out) throws Exception {
        String key = ctx.getCurrentKey();

        List<PendingScore> due = new ArrayList<>();
        for (PendingScore p : pendingBatch) {
            if (p.tx.sourceAccountId.equals(key)) {
                due.add(p);
            }
        }
        if (due.isEmpty()) {
            return;
        }

        boolean needsScoring = due.stream().anyMatch(p -> p.score == null);
        if (needsScoring) {
            scoreBatch();
        }

        for (PendingScore p : due) {
            finalizeDecision(p, out);
        }
    }

    private void scoreBatch() throws Exception {
        List<PendingScore> unscored = new ArrayList<>();
        for (PendingScore p : pendingBatch) {
            if (p.score == null) {
                unscored.add(p);
            }
        }
        if (unscored.isEmpty()) {
            return;
        }

        float[][] featuresBatch = new float[unscored.size()][];
        for (int i = 0; i < unscored.size(); i++) {
            featuresBatch[i] = unscored.get(i).features;
        }

        float[] scores = fraudScorer.scoreBatch(featuresBatch);
        for (int i = 0; i < unscored.size(); i++) {
            unscored.get(i).score = scores[i];
        }
    }

    private void finalizeDecision(PendingScore pending, Collector<FraudDecision> out) throws Exception {
        float mlScore = pending.score;
        DecisionStatus status = fraudScorer.isFraud(mlScore) ? DecisionStatus.ALERT : DecisionStatus.APPROVED;
        featureExtractor.finalizeAvgFlag(pending.tx, status == DecisionStatus.APPROVED);
        FraudDecision mlDecision = new FraudDecision(pending.tx, status, null);
        mlDecision.mlScore = mlScore;
        out.collect(mlDecision);
        pendingBatch.remove(pending);
    }

    @Override
    public void processBroadcastElement(FraudRule rule, Context ctx, Collector<FraudDecision> out) throws Exception {
        BroadcastState<String, FraudRule> state = ctx.getBroadcastState(RuleStateDescriptor.DESCRIPTOR);
        if (rule.enabled) {
            state.put(rule.ruleId, rule);
        } else {
            state.remove(rule.ruleId);
        }
    }
}
