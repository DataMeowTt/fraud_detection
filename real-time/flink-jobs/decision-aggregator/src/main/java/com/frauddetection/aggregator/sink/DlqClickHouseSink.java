package com.frauddetection.aggregator.sink;

import com.clickhouse.jdbc.ClickHouseDriver;
import com.frauddetection.common.model.DlqRecord;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

/**
 * Copies DLQ records into fraud_detection.dlq_records for the DLQ dashboard. The Kafka DLQ topic written
 * alongside it stays the source of truth for replay. DLQ volume is normally tiny, so this is a plain
 * synchronous writer: it inserts once 500 records or 1s worth are buffered, and always on checkpoint.
 */
public class DlqClickHouseSink implements Sink<DlqRecord> {

    private static final String URL = System.getenv().getOrDefault(
            "CLICKHOUSE_URL", "jdbc:clickhouse://clickhouse:8123/fraud_detection");

    private final String dlqTopic;

    public DlqClickHouseSink(String dlqTopic) {
        this.dlqTopic = dlqTopic;
    }

    @Override
    @SuppressWarnings("deprecation")
    public SinkWriter<DlqRecord> createWriter(Sink.InitContext context) throws IOException {
        return new DlqWriter(URL, dlqTopic);
    }

    static class DlqWriter implements SinkWriter<DlqRecord> {

        private static final String SQL = """
                INSERT INTO fraud_detection.dlq_records
                (dlq_topic, source_topic, `partition`, `offset`, stage, error_type, error_message, tx_id, attempt,
                 raw_payload, failed_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """;

        private static final int  BATCH_SIZE  = 500;
        private static final long MAX_WAIT_MS = 1_000;

        private final String dlqTopic;
        private final Connection conn;
        private final PreparedStatement stmt;
        private final List<DlqRecord> buffer = new ArrayList<>();
        private long firstBufferedAt;

        DlqWriter(String url, String dlqTopic) throws IOException {
            this.dlqTopic = dlqTopic;
            try {
                conn = new ClickHouseDriver().connect(url, new Properties());  // see ClickHouseSink
                stmt = conn.prepareStatement(SQL);
            } catch (Exception e) {
                throw new IOException("Failed to connect to ClickHouse", e);
            }
        }

        @Override
        public void write(DlqRecord record, Context context) throws IOException {
            if (buffer.isEmpty()) {
                firstBufferedAt = System.currentTimeMillis();
            }
            buffer.add(record);
            if (buffer.size() >= BATCH_SIZE || System.currentTimeMillis() - firstBufferedAt >= MAX_WAIT_MS) {
                insertBuffered();
            }
        }

        @Override
        public void flush(boolean endOfInput) throws IOException {
            insertBuffered();
        }

        private void insertBuffered() throws IOException {
            if (buffer.isEmpty()) {
                return;
            }
            try {
                for (DlqRecord d : buffer) {
                    stmt.setString(1, dlqTopic);
                    stmt.setString(2, d.sourceTopic);
                    stmt.setInt(3, d.partition);
                    stmt.setLong(4, d.offset);
                    stmt.setString(5, d.stage == null ? "" : d.stage.name());
                    stmt.setString(6, d.errorType == null ? "" : d.errorType.name());
                    stmt.setString(7, d.errorMessage == null ? "" : d.errorMessage);
                    stmt.setString(8, d.txId);
                    stmt.setInt(9, d.attempt);
                    stmt.setString(10, d.rawPayload == null ? "" : d.rawPayload);
                    stmt.setTimestamp(11, Timestamp.from(Instant.parse(d.failedAt)));
                    stmt.addBatch();
                }
                stmt.executeBatch();
                buffer.clear();
            } catch (Exception e) {
                throw new IOException("ClickHouse DLQ insert failed", e);
            }
        }

        @Override
        public void close() throws Exception {
            insertBuffered();
            stmt.close();
            conn.close();
        }
    }
}
