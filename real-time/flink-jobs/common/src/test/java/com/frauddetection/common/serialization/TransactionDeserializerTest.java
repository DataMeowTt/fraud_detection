package com.frauddetection.common.serialization;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.frauddetection.common.model.DlqRecord;
import com.frauddetection.common.model.Transaction;
import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.flink.types.Either;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TransactionDeserializerTest {

    private static final String SCHEMA_PATH = "../../schemas/transaction-schema.json";
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String VALID = """
            {"tx_id": "tx_0123456789abcdef0123456789abcdef",
             "event_timestamp": "2026-01-01T14:00:00.000Z",
             "produced_at": "2026-11-02T08:12:50.469251Z",
             "amount": 499000, "txn_type": "PAYMENT", "channel": "POS",
             "source_account": {"source_account_id": "ACC_00001", "card_type": "Credit"},
             "counterparty_type": "P2M",
             "target_account": {"target_account_id": "ACC_00002",
                                "merchant_id": "MER_00002", "mcc": "7995"},
             "is_new_device": false, "is_jailbroken": false,
             "gps_lat": 21.0285, "gps_lon": 105.8542, "ip_prefix": "14.232.208",
             "behavior": {"session_duration": 42.5, "failed_login_count": 0, "failed_pin_count": 1}}
            """;

    private TransactionDeserializer deserializer;

    @BeforeEach
    void setUp() throws Exception {
        deserializer = new TransactionDeserializer(SCHEMA_PATH);
        deserializer.open(null);
    }

    private Either<Transaction, DlqRecord> deserialize(ConsumerRecord<byte[], byte[]> record) {
        List<Either<Transaction, DlqRecord>> out = new ArrayList<>();
        deserializer.deserialize(record, new ListCollector<>(out));
        assertEquals(1, out.size());
        return out.get(0);
    }

    private static ConsumerRecord<byte[], byte[]> record(String payload) {
        return new ConsumerRecord<>("transactions", 3, 42L, null, payload.getBytes(StandardCharsets.UTF_8));
    }

    private static String withField(String field, Object value) throws Exception {
        ObjectNode node = (ObjectNode) MAPPER.readTree(VALID);
        node.set(field, MAPPER.valueToTree(value));
        return MAPPER.writeValueAsString(node);
    }

    @Test
    void validPayload_isEmittedAsTransaction() {
        Either<Transaction, DlqRecord> result = deserialize(record(VALID));

        assertTrue(result.isLeft());
        Transaction tx = result.left();
        assertEquals("ACC_00001", tx.sourceAccountId());
        assertEquals(499_000L, tx.amount);
        assertEquals("7995", tx.targetAccount.mcc);
        assertEquals(1, tx.behavior.failedPinCount);
        assertEquals(0, result.left().replayAttempt);
    }

    @Test
    void malformedJson_isInvalidJson() {
        DlqRecord dlq = deserialize(record("{\"tx_id\": ")).right();

        assertEquals(DlqRecord.ErrorType.INVALID_JSON, dlq.errorType);
        assertEquals(DlqRecord.Stage.DESERIALIZE, dlq.stage);
        assertNull(dlq.txId);
        assertEquals("transactions", dlq.sourceTopic);
        assertEquals(3, dlq.partition);
        assertEquals(42L, dlq.offset);
    }

    @Test
    void emptyPayload_isInvalidJson() {
        assertEquals(DlqRecord.ErrorType.INVALID_JSON, deserialize(record("")).right().errorType);
    }

    @Test
    void schemaViolation_keepsTxIdAndRawPayload() throws Exception {
        String payload = withField("txn_type", "REFUND");
        DlqRecord dlq = deserialize(record(payload)).right();

        assertEquals(DlqRecord.ErrorType.SCHEMA_VIOLATION, dlq.errorType);
        assertEquals("tx_0123456789abcdef0123456789abcdef", dlq.txId);
        assertTrue(dlq.errorMessage.contains("txn_type"), dlq.errorMessage);
        assertEquals(payload, dlq.rawPayload);
    }

    @Test
    void unknownField_isSchemaViolation() throws Exception {
        assertEquals(DlqRecord.ErrorType.SCHEMA_VIOLATION,
                deserialize(record(withField("extra", 1))).right().errorType);
    }

    @Test
    void unparseableTimestamp_isSchemaViolationInsteadOfFailingTheJob() throws Exception {
        DlqRecord dlq = deserialize(record(withField("event_timestamp", "2026-01-01 14:00:00"))).right();

        assertEquals(DlqRecord.ErrorType.SCHEMA_VIOLATION, dlq.errorType);
    }

    @Test
    void attemptHeader_isCarriedOnBothOutcomes() throws Exception {
        ConsumerRecord<byte[], byte[]> good = record(VALID);
        good.headers().add(DlqRecord.ATTEMPT_HEADER, "2".getBytes(StandardCharsets.UTF_8));
        assertEquals(2, deserialize(good).left().replayAttempt);

        ConsumerRecord<byte[], byte[]> bad = record(withField("amount", "x"));
        bad.headers().add(DlqRecord.ATTEMPT_HEADER, "2".getBytes(StandardCharsets.UTF_8));
        assertEquals(2, deserialize(bad).right().attempt);
    }

    @Test
    void warmupHeader_marksTheTransaction() {
        assertEquals(false, deserialize(record(VALID)).left().warmup);

        ConsumerRecord<byte[], byte[]> warm = record(VALID);
        warm.headers().add(Transaction.WARMUP_HEADER, "1".getBytes(StandardCharsets.UTF_8));
        assertTrue(deserialize(warm).left().warmup);
    }

    @Test
    void recordTimestamp_isCarriedAsKafkaAt() {
        assertNull(deserialize(record(VALID)).left().kafkaAt, "no timestamp on the record");

        ConsumerRecord<byte[], byte[]> appended = new ConsumerRecord<>("transactions", 3, 42L,
                1_767_225_600_123L, org.apache.kafka.common.record.TimestampType.LOG_APPEND_TIME, 0, 0, null,
                VALID.getBytes(StandardCharsets.UTF_8), new org.apache.kafka.common.header.internals.RecordHeaders(),
                java.util.Optional.empty());
        assertEquals("2026-01-01T00:00:00.123Z", deserialize(appended).left().kafkaAt);
    }
}
