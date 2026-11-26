package com.frauddetection.aggregator.pipeline;

import com.frauddetection.common.model.FraudDecision;
import com.frauddetection.ml.features.FeatureExtractor;
import com.frauddetection.ml.scorer.FraudScorer;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Histogram;
import org.apache.flink.runtime.metrics.DescriptiveStatisticsHistogram;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Keyed by txId: joins the SOURCE and TARGET parts of a transaction.
 * Rules / CEP decided -> emit it. Otherwise target_receiving_3h goes into the features (P2P only) and the tx is
 * ML scored:
 * BLOCK (>= threshold) / ALERT (just under it) / APPROVED.
 *
 * If a part is still missing after JOIN_TIMEOUT_MS: a lone SOURCE part is decided without target_receiving_3h
 * (NaN); a lone TARGET part is dropped (its SOURCE copy was dead-lettered).
 * ML scores are batched across keys (up to MAX_BATCH_SIZE or MAX_WAIT_MS) to amortize the XGBoost call.
 * <p>
 * Metric decisionLatencyMs: histogram of decided_at - kafka_at (non-warmup txs), exported to Prometheus as
 * flink_taskmanager_job_task_operator_decisionLatencyMs{quantile="0.99",...}, one series per subtask.
 */
public class DecisionMerger extends KeyedProcessFunction<String, PartialResult, FraudDecision> {

    static final long JOIN_TIMEOUT_MS = 2_000;
    private static final int MAX_BATCH_SIZE = 1024;
    private static final long MAX_WAIT_MS = 30;
    private static final int LATENCY_WINDOW = 10_000;  // decisions kept per subtask for the quantiles

    private static class PendingScore {
        final PartialResult source;
        Float score;

        PendingScore(PartialResult source) {
            this.source = source;
        }
    }

    // the part that arrived first, until the other one comes
    private transient ValueState<PartialResult> firstPart;
    private FraudScorer fraudScorer;
    private transient List<PendingScore> pendingBatch;
    private transient Histogram decisionLatencyMs;

    @Override
    public void open(Configuration parameters) throws Exception {
        ValueStateDescriptor<PartialResult> desc = new ValueStateDescriptor<>("merger.firstPart", PartialResult.class);
        desc.enableTimeToLive(StateTtlConfig.newBuilder(Duration.ofMinutes(10)).build());
        firstPart = getRuntimeContext().getState(desc);
        fraudScorer = openScorer();
        pendingBatch = new ArrayList<>();
        decisionLatencyMs = getRuntimeContext().getMetricGroup()
                .histogram("decisionLatencyMs", new DescriptiveStatisticsHistogram(LATENCY_WINDOW));
    }

    // overridden in tests (no S3)
    FraudScorer openScorer() throws Exception {
        FraudScorer scorer = new FraudScorer();
        scorer.open();
        return scorer;
    }

    @Override
    public void processElement(PartialResult part, Context ctx, Collector<FraudDecision> out) throws Exception {
        PartialResult first = firstPart.value();
        if (first == null) {
            firstPart.update(part);
            ctx.timerService().registerProcessingTimeTimer(
                    ctx.timerService().currentProcessingTime() + JOIN_TIMEOUT_MS);
            return;
        }
        if (first.keyType == part.keyType) {
            return;  // at-least-once replay: the same part twice, keep waiting for the other one
        }
        firstPart.clear();
        PartialResult source = part.keyType == KeyedTx.KeyType.SOURCE ? part : first;
        PartialResult target = part.keyType == KeyedTx.KeyType.TARGET ? part : first;
        decide(source, target.targetReceiving3h, ctx, out);
    }

    private void decide(PartialResult source, Integer targetReceiving3h, Context ctx, Collector<FraudDecision> out)
            throws Exception {
        if (source.decision != null) {
            source.decision.decidedAt = Instant.now().toString();  // latency includes the join
            emit(source.decision, out);
            return;
        }
        // P2P only, as in training: for merchants / own accounts the count only reflects traffic
        if (targetReceiving3h != null && "P2P".equals(source.tx.counterpartyType)) {
            source.features[FeatureExtractor.TARGET_RECEIVING_3H] = targetReceiving3h;
        }
        PendingScore pending = new PendingScore(source);
        pendingBatch.add(pending);
        if (pendingBatch.size() >= MAX_BATCH_SIZE) {
            scoreBatch();
        }
        if (pending.score != null) {
            finalizeDecision(pending, out);
        } else {
            ctx.timerService().registerProcessingTimeTimer(ctx.timerService().currentProcessingTime() + MAX_WAIT_MS);
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<FraudDecision> out) throws Exception {
        // join timeout (the batch timers only exist once the join is done and firstPart is cleared)
        PartialResult lone = firstPart.value();
        if (lone != null) {
            firstPart.clear();
            if (lone.keyType == KeyedTx.KeyType.SOURCE) {
                decide(lone, null, ctx, out);
            }
            return;
        }

        String txId = ctx.getCurrentKey();
        List<PendingScore> due = new ArrayList<>();
        for (PendingScore p : pendingBatch) {
            if (p.source.txId.equals(txId)) {
                due.add(p);
            }
        }
        if (due.isEmpty()) {
            return;
        }
        if (due.stream().anyMatch(p -> p.score == null)) {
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
            featuresBatch[i] = unscored.get(i).source.features;
        }
        float[] scores = fraudScorer.scoreBatch(featuresBatch);
        for (int i = 0; i < unscored.size(); i++) {
            unscored.get(i).score = scores[i];
        }
    }

    private void finalizeDecision(PendingScore pending, Collector<FraudDecision> out) {
        float mlScore = pending.score;
        FraudDecision mlDecision = new FraudDecision(pending.source.tx, fraudScorer.decide(mlScore), null);
        mlDecision.mlScore = mlScore;
        mlDecision.features = pending.source.features;
        emit(mlDecision, out);
        pendingBatch.remove(pending);
    }

    private void emit(FraudDecision d, Collector<FraudDecision> out) {
        if (d.kafkaAt != null && !d.warmup) {
            decisionLatencyMs.update(Instant.parse(d.decidedAt).toEpochMilli() - Instant.parse(d.kafkaAt).toEpochMilli());
        }
        out.collect(d);
    }
}
