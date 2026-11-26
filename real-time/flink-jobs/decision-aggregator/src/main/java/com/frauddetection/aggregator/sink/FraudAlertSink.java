package com.frauddetection.aggregator.sink;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.frauddetection.common.model.FraudDecision;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;

import java.nio.charset.StandardCharsets;

/**
 * Publishes every non-APPROVED decision (ALERT / BLOCK) to the fraud-alerts topic, as JSON keyed by tx_id.
 * Seconds earlier than the Iceberg table, which only sees a decision after the next checkpoint commit.
 */
public final class FraudAlertSink {

    public static final String TOPIC = "fraud-alerts";

    private FraudAlertSink() {}

    public static KafkaSink<FraudDecision> create(String bootstrapServers) {
        return KafkaSink.<FraudDecision>builder()
                .setBootstrapServers(bootstrapServers)
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setRecordSerializer(KafkaRecordSerializationSchema.<FraudDecision>builder()
                        .setTopic(TOPIC)
                        .setKeySerializationSchema(d -> d.txId.getBytes(StandardCharsets.UTF_8))
                        .setValueSerializationSchema(new Json())
                        .build())
                .build();
    }

    static class Json implements SerializationSchema<FraudDecision> {

        private static final ObjectMapper MAPPER = new ObjectMapper();

        @Override
        public byte[] serialize(FraudDecision d) {
            ObjectNode node = MAPPER.createObjectNode()
                    .put("tx_id", d.txId)
                    .put("source_account_id", d.sourceAccountId)
                    .put("target_account_id", d.targetAccountId)
                    .put("amount", d.amount)
                    .put("decision", d.status.name())
                    .put("rule_hit", d.ruleName)
                    .put("cep_pattern", d.cepPattern)
                    .put("ml_score", d.mlScore)
                    .put("event_time", d.eventTime)
                    .put("produced_at", d.producedAt)
                    .put("kafka_at", d.kafkaAt)
                    .put("decided_at", d.decidedAt);
            return node.toString().getBytes(StandardCharsets.UTF_8);
        }
    }
}
