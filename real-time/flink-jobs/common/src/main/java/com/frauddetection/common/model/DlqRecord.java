package com.frauddetection.common.model;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;

public class DlqRecord implements Serializable {
    public static final String ATTEMPT_HEADER = "x-dlq-attempt";

    public enum Stage { DESERIALIZE, PROCESS }

    public enum ErrorType { INVALID_JSON, SCHEMA_VIOLATION, MAPPING_ERROR, PROCESSING_ERROR }

    public String    sourceTopic;
    public int       partition;
    public long      offset;
    public String    rawPayload;
    public Stage     stage;
    public ErrorType errorType;
    public String    errorMessage;
    public String    txId;       // null when the payload is unreadable or isn't a transaction
    public int       attempt;    // replays so far (0 = original message)
    public String    failedAt;

    public DlqRecord() {}

    public DlqRecord(String sourceTopic, int partition, long offset, String rawPayload, Stage stage,
                     ErrorType errorType, String errorMessage, String txId, int attempt) {
        this.sourceTopic  = sourceTopic;
        this.partition    = partition;
        this.offset       = offset;
        this.rawPayload   = rawPayload;
        this.stage        = stage;
        this.errorType    = errorType;
        this.errorMessage = errorMessage;
        this.txId         = txId;
        this.attempt      = attempt;
        this.failedAt     = java.time.Instant.now().toString();
    }

    public static DlqRecord fromKafka(ConsumerRecord<byte[], byte[]> record, ErrorType errorType,
                                      String errorMessage, String txId) {
        String raw = record.value() == null ? null : new String(record.value(), StandardCharsets.UTF_8);
        return new DlqRecord(record.topic(), record.partition(), record.offset(), raw, Stage.DESERIALIZE,
                errorType, errorMessage, txId, attemptOf(record));
    }

    public static int attemptOf(ConsumerRecord<byte[], byte[]> record) {
        Header header = record.headers().lastHeader(ATTEMPT_HEADER);
        if (header == null) {
            return 0;
        }
        try {
            return Integer.parseInt(new String(header.value(), StandardCharsets.UTF_8).trim());
        } catch (NumberFormatException e) {
            return 0;
        }
    }
}
