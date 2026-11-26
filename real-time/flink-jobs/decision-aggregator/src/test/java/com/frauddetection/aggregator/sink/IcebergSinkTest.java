package com.frauddetection.aggregator.sink;

import com.frauddetection.common.model.DecisionStatus;
import com.frauddetection.common.model.DlqRecord;
import com.frauddetection.common.model.FraudDecision;
import com.frauddetection.common.model.Transaction;
import com.frauddetection.ml.features.FeatureExtractor;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.Serializable;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * The rows built by IcebergRows against the real table definitions in infra/iceberg/create_tables.py:
 * same column order, and a MiniCluster job writing them through IcebergSink (HASH, upsert off) into a local
 * Hadoop table created from that schema + partition spec.
 */
class IcebergSinkTest {

    private static final Path CREATE_TABLES = Path.of("../../../infra/iceberg/create_tables.py");
    private static final String PRODUCED_AT = "2026-01-01T02:00:00.123456Z";

    @Test
    void columnOrder_matchesCreateTables() throws Exception {
        String py = Files.readString(CREATE_TABLES);
        assertEquals(List.of(FeatureExtractor.FEATURE_NAMES), quoted(block(py, "FEATURES = [", "]")));
        assertEquals(IcebergRows.DECISION_COLUMNS, names(schema(py, "decision")));
        assertEquals(IcebergRows.ENRICHED_COLUMNS, names(schema(py, "enriched")));
        assertEquals(IcebergRows.DLQ_COLUMNS, names(schema(py, "dlq")));
        assertEquals(IcebergRows.RAW_COLUMNS, names(schema(py, "raw")));
    }

    @Test
    void writesEveryTable(@TempDir Path dir) throws Exception {
        String py = Files.readString(CREATE_TABLES);

        FraudDecision decision = decision();
        Table decisions = write(dir, py, "decision", "decision_transactions", decision, IcebergRows::decision);
        Record d = single(decisions);
        assertEquals("t1", d.getField("tx_id"));
        assertEquals(new BigDecimal("1500000.00"), d.getField("amount"));
        assertEquals("BLOCK", d.getField("decision"));
        assertEquals(0.97f, d.getField("ml_score"));
        assertNull(d.getField("rule_hit"));
        assertEquals(OffsetDateTime.of(2026, 1, 1, 2, 0, 0, 123_456_000, ZoneOffset.UTC), d.getField("produced_at"));

        Record e = single(write(dir, py, "enriched", "enriched_transactions", decision, IcebergRows::enriched));
        assertEquals(1f, e.getField(FeatureExtractor.FEATURE_NAMES[0]));
        assertNull(e.getField(FeatureExtractor.FEATURE_NAMES[FeatureExtractor.TARGET_RECEIVING_3H]), "NaN -> NULL");

        DlqRecord dlq = new DlqRecord("transactions", 3, 42L, "{bad", DlqRecord.Stage.DESERIALIZE,
                DlqRecord.ErrorType.INVALID_JSON, "boom", null, 1);
        Record q = single(write(dir, py, "dlq", "dlq_records", dlq, new DlqRows()));
        assertEquals("transactions-dlq", q.getField("dlq_topic"));
        assertEquals(42L, q.getField("offset"));
        assertEquals("INVALID_JSON", q.getField("error_type"));

        Record r = single(write(dir, py, "raw", "raw_transactions", raw(), IcebergRows::raw));
        assertEquals(true, r.getField("is_fraud"));
        assertEquals("BRUTE_FORCE", r.getField("fraud_pattern"));
        assertEquals(3, r.getField("failed_pin_count"));
    }

    static class DlqRows implements MapFunction<DlqRecord, RowData>, Serializable {
        @Override
        public RowData map(DlqRecord r) {
            return IcebergRows.dlq("transactions-dlq", r);
        }
    }

    private static <T> Table write(Path dir, String py, String var, String tableName, T value,
                                   MapFunction<T, RowData> toRow) throws Exception {
        String location = dir.resolve(tableName).toUri().toString();
        Schema schema = schema(py, var);
        Table table = new HadoopTables(new Configuration()).create(schema, partitionSpec(py, schema, tableName), location);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);
        IcebergSink sink = new IcebergSink(TableLoader.fromHadoopTable(location), 1);
        sink.append(sink.rows(env.fromData(List.of(value)), toRow, "rows"), "sink");
        env.execute();

        table.refresh();
        return table;
    }

    private static Record single(Table table) throws Exception {
        List<Record> rows = new ArrayList<>();
        try (CloseableIterable<Record> it = IcebergGenerics.read(table).build()) {
            it.forEach(rows::add);
        }
        assertEquals(1, rows.size());
        return rows.get(0);
    }

    private static FraudDecision decision() {
        Transaction tx = new Transaction();
        tx.txId = "t1";
        tx.amount = 1_500_000;
        tx.eventTimestamp = "2026-01-01T01:59:58.500Z";
        tx.producedAt = PRODUCED_AT;
        tx.kafkaAt = "2026-01-01T02:00:00.200Z";
        tx.sourceAccount = new Transaction.SourceAccount();
        tx.sourceAccount.sourceAccountId = "ACC_1";
        tx.targetAccount = new Transaction.TargetAccount();
        tx.targetAccount.targetAccountId = "ACC_2";
        FraudDecision d = new FraudDecision(tx, DecisionStatus.BLOCK, null);
        d.mlScore = 0.97f;
        d.features = new float[FeatureExtractor.NUM_FEATURES];
        d.features[0] = 1f;
        d.features[FeatureExtractor.TARGET_RECEIVING_3H] = Float.NaN;
        return d;
    }

    private static RawTransaction raw() {
        RawTransaction tx = new RawTransaction();
        tx.txId = "t1";
        tx.eventTimestamp = "2026-01-01T01:59:58.500Z";
        tx.producedAt = PRODUCED_AT;
        tx.amount = 250_000;
        tx.txnType = "TRANSFER";
        tx.channel = "MOBILE";
        tx.counterpartyType = "P2P";
        tx.sourceAccount = new Transaction.SourceAccount();
        tx.sourceAccount.sourceAccountId = "ACC_1";
        tx.sourceAccount.cardType = "Debit";
        tx.targetAccount = new Transaction.TargetAccount();
        tx.targetAccount.targetAccountId = "ACC_2";
        tx.ipPrefix = "14.232.208";
        tx.behavior = new Transaction.Behavior();
        tx.behavior.sessionDuration = 12.5;
        tx.behavior.failedPinCount = 3;
        tx.isFraud = true;
        tx.fraudPattern = "BRUTE_FORCE";
        return tx;
    }

    // ── create_tables.py parsing ────────────────────────────────────────────────────────────────

    private static final Pattern COLUMN = Pattern.compile("\\(\"(\\w+)\", (\\w+)\\(([^)]*)\\), (True|False)\\)");

    /** `var = schema(...)` of create_tables.py as an Iceberg schema (field ids from 1, like the script). */
    static Schema schema(String py, String var) {
        String body = block(py, "\n" + var + " = schema(", "\n)");
        List<String> features = quoted(block(py, "FEATURES = [", "]"));
        List<Types.NestedField> fields = new ArrayList<>();
        for (String line : body.split("\n")) {
            if (line.contains("for name in FEATURES")) {
                for (String f : features) {
                    fields.add(Types.NestedField.optional(fields.size() + 1, f, Types.FloatType.get()));
                }
                continue;
            }
            Matcher m = COLUMN.matcher(line);
            if (m.find()) {
                Type type = type(m.group(2), m.group(3));
                int id = fields.size() + 1;
                fields.add(m.group(4).equals("True")
                        ? Types.NestedField.required(id, m.group(1), type)
                        : Types.NestedField.optional(id, m.group(1), type));
            }
        }
        return new Schema(fields);
    }

    private static PartitionSpec partitionSpec(String py, Schema schema, String tableName) {
        Matcher m = Pattern.compile("\"" + tableName + "\": \\(\\w+, by_(hour|day)\\(\\w+, \"(\\w+)\"\\)").matcher(py);
        if (!m.find()) {
            throw new IllegalStateException("no partition for " + tableName);
        }
        PartitionSpec.Builder b = PartitionSpec.builderFor(schema);
        return (m.group(1).equals("hour") ? b.hour(m.group(2), m.group(2) + "_hour") : b.day(m.group(2), m.group(2) + "_day")).build();
    }

    private static Type type(String name, String args) {
        return switch (name) {
            case "StringType" -> Types.StringType.get();
            case "TimestamptzType" -> Types.TimestampType.withZone();
            case "BooleanType" -> Types.BooleanType.get();
            case "IntegerType" -> Types.IntegerType.get();
            case "LongType" -> Types.LongType.get();
            case "FloatType" -> Types.FloatType.get();
            case "DoubleType" -> Types.DoubleType.get();
            case "DecimalType" -> {
                String[] ps = args.split(",");
                yield Types.DecimalType.of(Integer.parseInt(ps[0].trim()), Integer.parseInt(ps[1].trim()));
            }
            default -> throw new IllegalArgumentException("unknown type " + name);
        };
    }

    private static List<String> names(Schema schema) {
        return schema.columns().stream().map(Types.NestedField::name).toList();
    }

    private static String block(String text, String start, String end) {
        int from = text.indexOf(start);
        if (from < 0) {
            throw new IllegalStateException("not found: " + start.trim());
        }
        from += start.length();
        return text.substring(from, text.indexOf(end, from));
    }

    private static List<String> quoted(String text) {
        List<String> out = new ArrayList<>();
        Matcher m = Pattern.compile("\"(\\w+)\"").matcher(text);
        while (m.find()) {
            out.add(m.group(1));
        }
        return out;
    }
}
