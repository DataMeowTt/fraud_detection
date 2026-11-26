package com.frauddetection.common.serialization;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.frauddetection.common.model.DlqRecord;
import com.frauddetection.common.model.DlqRecord.ErrorType;
import com.frauddetection.common.model.Transaction;
import com.frauddetection.common.validation.SchemaValidator;
import com.networknt.schema.ValidationMessage;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.types.Either;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Set;
import java.util.stream.Collectors;

public class TransactionDeserializer implements KafkaRecordDeserializationSchema<Either<Transaction, DlqRecord>> {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String DEFAULT_SCHEMA_PATH = System.getenv().getOrDefault(
            "TRANSACTION_SCHEMA_PATH", "/opt/flink/schemas/transaction-schema.json");

    private final String schemaPath;
    private transient SchemaValidator validator;

    public TransactionDeserializer() {
        this(DEFAULT_SCHEMA_PATH);
    }

    public TransactionDeserializer(String schemaPath) {
        this.schemaPath = schemaPath;
    }

    @Override
    public void open(DeserializationSchema.InitializationContext context) throws Exception {
        validator = new SchemaValidator(schemaPath);
    }

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<Either<Transaction, DlqRecord>> out) {
        JsonNode node;
        try {
            node = MAPPER.readTree(record.value());
        } catch (Exception e) {
            out.collect(Either.Right(DlqRecord.fromKafka(record, ErrorType.INVALID_JSON, e.getMessage(), null)));
            return;
        }
        if (node == null || node.isMissingNode()) {
            out.collect(Either.Right(DlqRecord.fromKafka(record, ErrorType.INVALID_JSON, "empty payload", null)));
            return;
        }
        String txId = node.path("tx_id").asText(null);

        Set<ValidationMessage> errors = validator.validate(node);
        if (!errors.isEmpty()) {
            out.collect(Either.Right(DlqRecord.fromKafka(record, ErrorType.SCHEMA_VIOLATION, describe(errors), txId)));
            return;
        }

        Transaction tx;
        try {
            tx = MAPPER.treeToValue(node, Transaction.class);
        } catch (Exception e) {
            out.collect(Either.Right(DlqRecord.fromKafka(record, ErrorType.MAPPING_ERROR, e.getMessage(), txId)));
            return;
        }

        // both are parsed with Instant.parse downstream (watermarks, CEP, sink); reject them here instead of failing the job
        try {
            Instant.parse(tx.eventTimestamp);
            Instant.parse(tx.producedAt);
        } catch (DateTimeParseException e) {
            out.collect(Either.Right(DlqRecord.fromKafka(record, ErrorType.SCHEMA_VIOLATION,
                    "invalid timestamp: " + e.getMessage(), txId)));
            return;
        }

        tx.replayAttempt = DlqRecord.attemptOf(record);
        tx.warmup = record.headers().lastHeader(Transaction.WARMUP_HEADER) != null;
        tx.kafkaAt = record.timestamp() >= 0 ? Instant.ofEpochMilli(record.timestamp()).toString() : null;
        out.collect(Either.Left(tx));
    }

    private static String describe(Set<ValidationMessage> errors) {
        return errors.stream().map(ValidationMessage::getMessage).collect(Collectors.joining("; "));
    }

    @Override
    public TypeInformation<Either<Transaction, DlqRecord>> getProducedType() {
        return Types.EITHER(TypeInformation.of(Transaction.class), TypeInformation.of(DlqRecord.class));
    }
}
