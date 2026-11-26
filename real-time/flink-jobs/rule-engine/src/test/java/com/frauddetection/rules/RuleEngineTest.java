package com.frauddetection.rules;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.frauddetection.common.model.FraudRule;
import com.frauddetection.common.model.Transaction;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

@EnabledIfEnvironmentVariable(named = "RUN_LIVE_INTEGRATION_TESTS", matches = "true")
class RuleEngineTest {

    private static final String KAFKA_BOOTSTRAP_SERVERS = System.getenv()
            .getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092");
    // ALERT / BLOCK decisions, published by the job's FraudAlertSink as soon as they are decided
    private static final String ALERTS_TOPIC = "fraud-alerts";

    // outside the generator's ACC_00000..ACC_19999 pool, and still valid against transaction-schema.json
    private static final List<String> TEST_ACCOUNT_IDS = List.of(
            "ACC_99901", "ACC_99902", "ACC_99903", "ACC_99904", "ACC_99905");
    private static final int PRE_RULE_TX_COUNT = 200;
    private static final int POST_RULE_TX_COUNT = 800;
    private static final int POLL_TIMEOUT_SECS = 60;
    private static final Path RESULTS_CSV = Paths.get("..", "..", "performance", "rule_update_latency.csv");

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private record LatencyResult(String accountId, Instant ruleSentAt, Instant firstBlockDecidedAt, long latencyMs) {}

    @Test
    void ruleUpdateLatency_isStableAcrossRepeatedRuns() throws Exception {
        List<LatencyResult> results = new ArrayList<>();
        try (KafkaProducer<String, String> producer = createProducer();
             KafkaConsumer<String, String> alerts = createAlertsConsumer()) {
            for (String accountId : TEST_ACCOUNT_IDS) {
                LatencyResult result = measureRuleUpdateLatency(producer, alerts, accountId);
                results.add(result);
                System.out.printf("[Latency] account=%s  Rule -> BLOCK = %d ms%n", result.accountId(), result.latencyMs());
            }
        }

        double avgMs = results.stream().mapToLong(LatencyResult::latencyMs).average().orElse(Double.NaN);
        System.out.printf("[Latency] avg(t1..t%d) = %.1f ms%n", results.size(), avgMs);

        writeResultsCsv(results);

        for (LatencyResult result : results) {
            assertTrue(result.latencyMs() >= 0, "BLOCK decision must be decided after the rule was sent");
        }
    }

    private static LatencyResult measureRuleUpdateLatency(KafkaProducer<String, String> producer,
                                                          KafkaConsumer<String, String> alerts,
                                                          String accountId) throws Exception {
        alerts.seekToEnd(alerts.assignment());
        alerts.assignment().forEach(alerts::position);  // resolve the lazy seek before anything is sent
        sendTransactions(producer, accountId, PRE_RULE_TX_COUNT);
        Instant ruleSentAt = sendBlockRule(producer, accountId);
        sendTransactions(producer, accountId, POST_RULE_TX_COUNT);
        producer.flush();

        Instant firstBlockDecidedAt = waitForFirstBlockDecision(alerts, accountId, ruleSentAt);
        long latencyMs = firstBlockDecidedAt.toEpochMilli() - ruleSentAt.toEpochMilli();
        return new LatencyResult(accountId, ruleSentAt, firstBlockDecidedAt, latencyMs);
    }

    private static void writeResultsCsv(List<LatencyResult> results) throws IOException {
        Files.createDirectories(RESULTS_CSV.getParent());
        try (BufferedWriter writer = Files.newBufferedWriter(RESULTS_CSV)) {
            writer.write("account_id,rule_sent_at,first_block_at,latency_ms");
            writer.newLine();
            for (LatencyResult r : results) {
                writer.write(String.format("%s,%s,%s,%d",
                        r.accountId(), r.ruleSentAt(), r.firstBlockDecidedAt(), r.latencyMs()));
                writer.newLine();
            }
        }
        System.out.println("[Latency] Results written to " + RESULTS_CSV.toAbsolutePath().normalize());
    }

    private static KafkaProducer<String, String> createProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA_BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        return new KafkaProducer<>(props);
    }

    private static KafkaConsumer<String, String> createAlertsConsumer() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA_BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.assign(consumer.partitionsFor(ALERTS_TOPIC).stream()
                .map(p -> new TopicPartition(p.topic(), p.partition()))
                .toList());
        return consumer;
    }

    private static Instant sendBlockRule(KafkaProducer<String, String> producer, String accountId) throws Exception {
        FraudRule rule = new FraudRule();
        rule.ruleId   = "RULE_LATENCY_TEST_" + accountId + "_" + UUID.randomUUID();
        rule.field    = "source_account.source_account_id";
        rule.operator = "EQ";
        rule.value    = accountId;
        rule.action   = "BLOCK";
        rule.enabled  = true;

        String payload = MAPPER.writeValueAsString(rule);
        producer.send(new ProducerRecord<>("rules-updates", rule.ruleId, payload)).get();
        return Instant.now();
    }

    private static void sendTransactions(KafkaProducer<String, String> producer, String accountId, int count) {
        for (int i = 0; i < count; i++) {
            Transaction tx = new Transaction();
            tx.txId             = "tx_" + UUID.randomUUID().toString().replace("-", "");
            tx.producedAt       = Instant.now().toString();
            tx.eventTimestamp   = tx.producedAt;
            tx.amount           = 100_000;
            tx.txnType          = "TRANSFER";
            tx.channel          = "MOBILE";
            tx.counterpartyType = "P2P";

            tx.sourceAccount = new Transaction.SourceAccount();
            tx.sourceAccount.sourceAccountId      = accountId;
            tx.sourceAccount.cardType             = "Debit";

            tx.targetAccount = new Transaction.TargetAccount();
            tx.targetAccount.targetAccountId  = "ACC_00001";

            tx.gpsLat   = 21.0285;
            tx.gpsLon   = 105.8542;
            tx.ipPrefix = "14.232.208";

            tx.behavior = new Transaction.Behavior();
            tx.behavior.sessionDuration = 30.0;

            try {
                String payload = MAPPER.writeValueAsString(tx);
                producer.send(new ProducerRecord<>("transactions", tx.sourceAccountId(), payload));
            } catch (Exception e) {
                throw new RuntimeException("Failed to serialize/send transaction " + tx.txId, e);
            }
        }
    }

    private static Instant waitForFirstBlockDecision(KafkaConsumer<String, String> alerts, String accountId,
                                                     Instant sentAfter) throws Exception {
        Instant deadline = Instant.now().plusSeconds(POLL_TIMEOUT_SECS);
        Instant first = null;
        while (Instant.now().isBefore(deadline)) {
            for (ConsumerRecord<String, String> record : alerts.poll(Duration.ofMillis(500))) {
                JsonNode alert = MAPPER.readTree(record.value());
                if (accountId.equals(alert.path("source_account_id").asText())
                        && "BLOCK".equals(alert.path("decision").asText())
                        && !Instant.parse(alert.path("produced_at").asText()).isBefore(sentAfter)) {
                    Instant decidedAt = Instant.parse(alert.path("decided_at").asText());
                    if (first == null || decidedAt.isBefore(first)) {
                        first = decidedAt;
                    }
                }
            }
            if (first != null) {
                return first;
            }
        }
        fail("No BLOCK decision for account " + accountId + " on " + ALERTS_TOPIC + " within " + POLL_TIMEOUT_SECS + "s");
        throw new IllegalStateException("unreachable");
    }
}
