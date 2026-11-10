package com.frauddetection.common.serialization;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.frauddetection.common.model.DlqRecord;
import com.frauddetection.common.model.DlqRecord.ErrorType;
import com.frauddetection.common.model.FraudRule;
import com.frauddetection.common.validation.SchemaValidator;
import com.networknt.schema.ValidationMessage;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.types.Either;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.util.Set;
import java.util.stream.Collectors;

public class FraudRuleDeserializer implements KafkaRecordDeserializationSchema<Either<FraudRule, DlqRecord>> {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String SCHEMA_PATH = System.getenv().getOrDefault(
            "RULE_SCHEMA_PATH", "/opt/flink/schemas/rule-schema.json");

    private transient SchemaValidator validator;

    @Override
    public void open(DeserializationSchema.InitializationContext context) throws Exception {
        validator = new SchemaValidator(SCHEMA_PATH);
    }

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<Either<FraudRule, DlqRecord>> out) {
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

        Set<ValidationMessage> errors = validator.validate(node);
        if (!errors.isEmpty()) {
            out.collect(Either.Right(DlqRecord.fromKafka(record, ErrorType.SCHEMA_VIOLATION, describe(errors), null)));
            return;
        }

        try {
            out.collect(Either.Left(MAPPER.treeToValue(node, FraudRule.class)));
        } catch (Exception e) {
            out.collect(Either.Right(DlqRecord.fromKafka(record, ErrorType.MAPPING_ERROR, e.getMessage(), null)));
        }
    }

    private static String describe(Set<ValidationMessage> errors) {
        return errors.stream().map(ValidationMessage::getMessage).collect(Collectors.joining("; "));
    }

    @Override
    public TypeInformation<Either<FraudRule, DlqRecord>> getProducedType() {
        return Types.EITHER(TypeInformation.of(FraudRule.class), TypeInformation.of(DlqRecord.class));
    }
}
