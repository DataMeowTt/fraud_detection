package com.frauddetection.aggregator.sink;

import com.clickhouse.jdbc.ClickHouseDriver;
import com.frauddetection.common.model.FraudDecision;
import com.frauddetection.ml.features.FeatureExtractor;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;

import java.io.IOException;
import java.io.Serializable;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Batches decisions into a ClickHouse table: decision_transactions (default) or, via {@link #enriched()},
 * enriched_transactions (the ML feature vector + ml_score of each ML-scored transaction).
 */
public class ClickHouseSink implements Sink<FraudDecision> {

    private static final String URL = System.getenv().getOrDefault(
            "CLICKHOUSE_URL", "jdbc:clickhouse://clickhouse:8123/fraud_detection");

    static final String DECISIONS_SQL = """
            INSERT INTO fraud_detection.decision_transactions
            (tx_id, source_account_id, target_account_id, amount, rule_hit, cep_pattern, ml_score, event_time, produced_at, decided_at, decision, kafka_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    // one column per model feature, named and ordered as FeatureExtractor.FEATURE_NAMES
    static final String ENRICHED_SQL = "INSERT INTO fraud_detection.enriched_transactions (tx_id, "
            + String.join(", ", FeatureExtractor.FEATURE_NAMES) + ", ml_score) VALUES (?"
            + ", ?".repeat(FeatureExtractor.NUM_FEATURES + 1) + ")";

    interface RowBinder extends Serializable {
        void bind(PreparedStatement stmt, FraudDecision d) throws SQLException;
    }

    private final String sql;
    private final RowBinder binder;

    public ClickHouseSink() {
        this(DECISIONS_SQL, ClickHouseSink::bindDecision);
    }

    private ClickHouseSink(String sql, RowBinder binder) {
        this.sql = sql;
        this.binder = binder;
    }

    /** For ML-scored decisions only (features != null). */
    public static ClickHouseSink enriched() {
        return new ClickHouseSink(ENRICHED_SQL, ClickHouseSink::bindEnriched);
    }

    @Override
    @SuppressWarnings("deprecation")
    public SinkWriter<FraudDecision> createWriter(Sink.InitContext context) throws IOException {
        return new ClickHouseWriter(URL, sql, binder);
    }

    static void bindDecision(PreparedStatement stmt, FraudDecision d) throws SQLException {
        stmt.setString(1, d.txId);
        stmt.setString(2, d.sourceAccountId);
        stmt.setString(3, d.targetAccountId);
        stmt.setBigDecimal(4, java.math.BigDecimal.valueOf(d.amount));
        stmt.setString(5, d.ruleName);
        stmt.setString(6, d.cepPattern);
        if (d.mlScore != null) stmt.setFloat(7, d.mlScore);
        else                   stmt.setNull(7, java.sql.Types.FLOAT);
        stmt.setObject(8, java.sql.Timestamp.from(java.time.Instant.parse(d.eventTime)));
        stmt.setObject(9, java.sql.Timestamp.from(java.time.Instant.parse(d.producedAt)));
        stmt.setObject(10, java.sql.Timestamp.from(java.time.Instant.parse(d.decidedAt)));
        stmt.setString(11, d.status.name());
        if (d.kafkaAt != null) stmt.setObject(12, java.sql.Timestamp.from(java.time.Instant.parse(d.kafkaAt)));
        else                   stmt.setNull(12, java.sql.Types.TIMESTAMP);
    }

    // a missing feature (NaN for the model) is stored as NULL
    static void bindEnriched(PreparedStatement stmt, FraudDecision d) throws SQLException {
        stmt.setString(1, d.txId);
        for (int i = 0; i < FeatureExtractor.NUM_FEATURES; i++) {
            float v = d.features[i];
            if (Float.isNaN(v)) stmt.setNull(i + 2, java.sql.Types.FLOAT);
            else                stmt.setFloat(i + 2, v);
        }
        stmt.setFloat(FeatureExtractor.NUM_FEATURES + 2, d.mlScore);
    }

    static class ClickHouseWriter implements SinkWriter<FraudDecision> {

        private static final int  BATCH_SIZE  = 500;
        private static final long MAX_WAIT_MS = 500;

        private final Connection        conn;
        private final PreparedStatement stmt;
        private final RowBinder         binder;
        private final LinkedBlockingQueue<FraudDecision> queue = new LinkedBlockingQueue<>();
        private final AtomicLong enqueued  = new AtomicLong(0);
        private final AtomicLong committed = new AtomicLong(0);
        private volatile boolean   running    = true;
        private volatile boolean   forceFlush = false;
        private volatile IOException flushError = null;
        private final Thread flusher;

        ClickHouseWriter(String url, String sql, RowBinder binder) throws IOException {
            this.binder = binder;
            try {
                // driver used directly: DriverManager can miss drivers loaded by Flink's per-job classloader when
                // several sink writers open connections concurrently ("No suitable driver found")
                conn = new ClickHouseDriver().connect(url, new Properties());
                stmt = conn.prepareStatement(sql);
            } catch (Exception e) {
                throw new IOException("Failed to connect to ClickHouse", e);
            }
            flusher = new Thread(this::flushLoop, "clickhouse-flusher");
            flusher.setDaemon(true);
            flusher.start();
        }

        private void flushLoop() {
            List<FraudDecision> batch = new ArrayList<>(BATCH_SIZE);
            long batchStartMs = 0;
            while (running || !queue.isEmpty()) {
                try {
                    FraudDecision d = queue.poll(50, TimeUnit.MILLISECONDS);
                    if (d != null) {
                        if (batch.isEmpty()) {
                            batchStartMs = System.currentTimeMillis();
                        }
                        batch.add(d);
                        queue.drainTo(batch, BATCH_SIZE - batch.size());
                    }
                    boolean timedOut = !batch.isEmpty() && (System.currentTimeMillis() - batchStartMs >= MAX_WAIT_MS);
                    if (!batch.isEmpty() && (batch.size() >= BATCH_SIZE || forceFlush || !running || timedOut)) {
                        executeBatch(batch);
                        committed.addAndGet(batch.size());
                        batch.clear();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (Exception e) {
                    flushError = new IOException("ClickHouse batch flush failed", e);
                    break;
                }
            }
            if (!batch.isEmpty()) {
                try {
                    executeBatch(batch);
                    committed.addAndGet(batch.size());
                } catch (Exception e) {
                    if (flushError == null)
                        flushError = new IOException("ClickHouse final flush failed", e);
                }
            }
        }

        private void executeBatch(List<FraudDecision> batch) throws Exception {
            for (FraudDecision d : batch) {
                binder.bind(stmt, d);
                stmt.addBatch();
            }
            stmt.executeBatch();
        }

        @Override
        public void write(FraudDecision d, Context context) throws IOException {
            if (flushError != null) throw flushError;
            queue.offer(d);
            enqueued.incrementAndGet();
        }

        @Override
        public void flush(boolean endOfInput) throws IOException {
            forceFlush = true;
            long target = enqueued.get();
            while (committed.get() < target && flushError == null) {
                try {
                    Thread.sleep(10);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            forceFlush = false;
            if (flushError != null) throw flushError;
        }

        @Override
        public void close() throws Exception {
            running = false;
            flusher.join(30_000);
            if (stmt != null) stmt.close();
            if (conn != null) conn.close();
        }
    }
}
