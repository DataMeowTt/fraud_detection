package com.frauddetection.aggregator.sink;

import com.frauddetection.common.model.DlqRecord;
import com.frauddetection.common.model.FraudDecision;
import com.frauddetection.ml.features.FeatureExtractor;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Rows of the Iceberg tables in infra/iceberg/create_tables.py, field by field in the table's column order
 * (checked by IcebergRowsTest). Timestamps are UTC instants; Iceberg stores them with microsecond precision.
 */
public final class IcebergRows {

    static final List<String> DECISION_COLUMNS = List.of(
            "tx_id", "source_account_id", "target_account_id", "amount", "rule_hit", "cep_pattern", "ml_score",
            "event_time", "produced_at", "decided_at", "decision", "kafka_at");

    static final List<String> ENRICHED_COLUMNS = concat(List.of("tx_id", "produced_at"),
            List.of(FeatureExtractor.FEATURE_NAMES), List.of("ml_score"));

    static final List<String> DLQ_COLUMNS = List.of(
            "dlq_topic", "source_topic", "partition", "offset", "stage", "error_type", "error_message", "tx_id",
            "attempt", "raw_payload", "failed_at");

    static final List<String> RAW_COLUMNS = List.of(
            "tx_id", "event_timestamp", "produced_at", "amount", "txn_type", "channel",
            "source_account_id", "card_type", "counterparty_type", "target_account_id", "merchant_id", "mcc",
            "is_new_device", "is_jailbroken", "gps_lat", "gps_lon", "ip_prefix",
            "session_duration", "failed_login_count", "failed_pin_count", "is_fraud", "fraud_pattern");

    private IcebergRows() {}

    public static RowData decision(FraudDecision d) {
        return GenericRowData.of(
                str(d.txId), str(d.sourceAccountId), str(d.targetAccountId), money(d.amount),
                str(d.ruleName), str(d.cepPattern), d.mlScore,
                ts(d.eventTime), ts(d.producedAt), ts(d.decidedAt), str(d.status.name()), ts(d.kafkaAt));
    }

    /** ML-scored decisions only (features != null); a missing feature (NaN for the model) is stored as NULL. */
    public static RowData enriched(FraudDecision d) {
        GenericRowData row = new GenericRowData(ENRICHED_COLUMNS.size());
        row.setField(0, str(d.txId));
        row.setField(1, ts(d.producedAt));
        for (int i = 0; i < FeatureExtractor.NUM_FEATURES; i++) {
            float v = d.features[i];
            row.setField(i + 2, Float.isNaN(v) ? null : v);
        }
        row.setField(FeatureExtractor.NUM_FEATURES + 2, d.mlScore);
        return row;
    }

    public static RowData dlq(String dlqTopic, DlqRecord r) {
        return GenericRowData.of(
                str(dlqTopic), str(r.sourceTopic), r.partition, r.offset,
                str(r.stage == null ? null : r.stage.name()), str(r.errorType == null ? null : r.errorType.name()),
                str(r.errorMessage), str(r.txId), r.attempt, str(r.rawPayload), ts(r.failedAt));
    }

    public static RowData raw(RawTransaction tx) {
        return GenericRowData.of(
                str(tx.txId), ts(tx.eventTimestamp), ts(tx.producedAt), money(tx.amount),
                str(tx.txnType), str(tx.channel),
                str(tx.sourceAccountId()), str(tx.sourceAccount == null ? null : tx.sourceAccount.cardType),
                str(tx.counterpartyType), str(tx.targetAccountId()),
                str(tx.targetAccount == null ? null : tx.targetAccount.merchantId),
                str(tx.targetAccount == null ? null : tx.targetAccount.mcc),
                tx.isNewDevice, tx.isJailbroken, tx.gpsLat, tx.gpsLon, str(tx.ipPrefix),
                tx.behavior == null ? null : (float) tx.behavior.sessionDuration,
                tx.behavior == null ? null : tx.behavior.failedLoginCount,
                tx.behavior == null ? null : tx.behavior.failedPinCount,
                tx.isFraud, str(tx.fraudPattern));
    }

    private static StringData str(String s) {
        return s == null ? null : StringData.fromString(s);
    }

    private static TimestampData ts(String iso) {
        return iso == null ? null : TimestampData.fromInstant(Instant.parse(iso));
    }

    private static DecimalData money(long amount) {
        return DecimalData.fromBigDecimal(BigDecimal.valueOf(amount).setScale(2), 18, 2);
    }

    @SafeVarargs
    private static List<String> concat(List<String>... parts) {
        List<String> all = new ArrayList<>();
        for (List<String> p : parts) {
            all.addAll(p);
        }
        return List.copyOf(all);
    }
}
