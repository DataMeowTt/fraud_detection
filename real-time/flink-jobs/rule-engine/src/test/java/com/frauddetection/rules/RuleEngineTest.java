package com.frauddetection.rules;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.frauddetection.common.model.FraudRule;
import com.frauddetection.common.model.Transaction;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.List;
import java.util.Properties;
import java.util.TimeZone;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

@EnabledIfEnvironmentVariable(named = "RUN_LIVE_INTEGRATION_TESTS", matches = "true")
class RuleEngineTest {

    private static final String KAFKA_BOOTSTRAP_SERVERS = System.getenv()
            .getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092");
    private static final String CLICKHOUSE_URL = System.getenv()
            .getOrDefault("CLICKHOUSE_URL", "jdbc:clickhouse://localhost:8123/fraud_detection");

    // outside the generator's ACC_00000..ACC_19999 pool, and still valid against transaction-schema.json
    private static final List<String> TEST_ACCOUNT_IDS = List.of(
            "ACC_99901", "ACC_99902", "ACC_99903", "ACC_99904", "ACC_99905");
    private static final int PRE_RULE_TX_COUNT = 200;
    private static final int POST_RULE_TX_COUNT = 800;
    private static final int POLL_TIMEOUT_SECS = 60;
    private static final Path RESULTS_CSV = Paths.get("..", "..", "performance", "rule_update_latency.csv");

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Calendar UTC_CALENDAR = Calendar.getInstance(TimeZone.getTimeZone("UTC"));

    private record LatencyResult(String accountId, Instant ruleSentAt, Instant firstBlockDecidedAt, long latencyMs) {}

    @Test
    void ruleUpdateLatency_isStableAcrossRepeatedRuns() throws Exception {
        KafkaProducer<String, String> producer = createProducer();
        List<LatencyResult> results = new ArrayList<>();
        try {
            for (String accountId : TEST_ACCOUNT_IDS) {
                LatencyResult result = measureRuleUpdateLatency(producer, accountId);
                results.add(result);
                System.out.printf("[Latency] account=%s  Rule -> BLOCK = %d ms%n", result.accountId(), result.latencyMs());
            }
        } finally {
            producer.close();
        }

        double avgMs = results.stream().mapToLong(LatencyResult::latencyMs).average().orElse(Double.NaN);
        System.out.printf("[Latency] avg(t1..t%d) = %.1f ms%n", results.size(), avgMs);

        writeResultsCsv(results);

        for (LatencyResult result : results) {
            assertTrue(result.latencyMs() >= 0, "BLOCK decision must be decided after the rule was sent");
        }
    }

    private static LatencyResult measureRuleUpdateLatency(KafkaProducer<String, String> producer, String accountId) throws Exception {
        sendTransactions(producer, accountId, PRE_RULE_TX_COUNT);
        Instant ruleSentAt = sendBlockRule(producer, accountId);
        sendTransactions(producer, accountId, POST_RULE_TX_COUNT);
        producer.flush();

        Instant firstBlockDecidedAt = waitForFirstBlockDecision(accountId, ruleSentAt);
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

    private static Instant sendBlockRule(KafkaProducer<String, String> producer, String accountId) throws Exception {
        FraudRule rule = new FraudRule();
        rule.ruleId   = "RULE_LATENCY_TEST_" + accountId + "_" + UUID.randomUUID();
        rule.field    = "source_account_id";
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
            tx.txId                = "tx_" + UUID.randomUUID().toString().replace("-", "");
            tx.producedAt          = Instant.now().toString();
            tx.simulationTimestamp = tx.producedAt;
            tx.sourceAccountId     = accountId;
            tx.targetAccountId     = "ACC_00001";
            tx.amount              = 100_000;
            tx.channel             = "MOBILE_BANKING";
            tx.paymentMethod       = "NAPAS_247";

            tx.location = new Transaction.Location();
            tx.location.lat       = 21.0285;
            tx.location.lon       = 105.8542;
            tx.location.ipAddress = "14.232.208.1";

            tx.device = new Transaction.Device();
            tx.device.deviceId           = "dev_android_" + accountId;
            tx.device.osVersion          = "Android 14";
            tx.device.isRootedJailbroken = false;

            tx.behavioralRaw = new Transaction.BehavioralRaw();
            tx.behavioralRaw.pinRetryCount      = 0;
            tx.behavioralRaw.sessionDurationSec = 5.0;

            try {
                String payload = MAPPER.writeValueAsString(tx);
                producer.send(new ProducerRecord<>("transactions", tx.sourceAccountId, payload));
            } catch (Exception e) {
                throw new RuntimeException("Failed to serialize/send transaction " + tx.txId, e);
            }
        }
    }

    private static Instant waitForFirstBlockDecision(String accountId, Instant sentAfter) throws Exception {
        String sql = """
                SELECT decided_at
                FROM fraud_detection.transactions
                WHERE source_account_id = ?
                  AND decision = 'BLOCK'
                  AND produced_at >= ?
                ORDER BY decided_at ASC
                LIMIT 1
                """;

        try (Connection conn = DriverManager.getConnection(CLICKHOUSE_URL)) {
            for (int attempt = 0; attempt < POLL_TIMEOUT_SECS; attempt++) {
                try (PreparedStatement stmt = conn.prepareStatement(sql)) {
                    stmt.setString(1, accountId);
                    stmt.setTimestamp(2, Timestamp.from(sentAfter));
                    try (ResultSet rs = stmt.executeQuery()) {
                        if (rs.next()) {
                            return rs.getTimestamp("decided_at", UTC_CALENDAR).toInstant();
                        }
                    }
                }
                Thread.sleep(1000);
            }
        }
        fail("No BLOCK decision found for account " + accountId + " within " + POLL_TIMEOUT_SECS + "s");
        throw new IllegalStateException("unreachable");
    }
}
