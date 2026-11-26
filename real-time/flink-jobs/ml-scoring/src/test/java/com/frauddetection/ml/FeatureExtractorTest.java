package com.frauddetection.ml;

import com.frauddetection.common.model.Transaction;
import com.frauddetection.ml.features.AccountProfile;
import com.frauddetection.ml.features.FeatureExtractor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FeatureExtractorTest {

    private static final Instant BASE = Instant.parse("2026-01-01T02:00:00Z");  // 09:00 in Vietnam
    private static final double HANOI_LAT = 21.0285;
    private static final double HANOI_LON = 105.8542;
    private static final float EPS = 1e-4f;

    private static final AccountProfile RETIREE = new AccountProfile(
            "RETIREE", Set.of("ACC_FRIEND"), 1_000_000.0, 2_000_000.0, 4_000_000.0);

    // feeds every tx to the extractor like KeyedStage: extract (with the given profile), then record
    private static class ExtractFunction extends KeyedProcessFunction<String, Transaction, float[]> {
        private final AccountProfile profile;
        private transient FeatureExtractor extractor;

        ExtractFunction(AccountProfile profile) {
            this.profile = profile;
        }

        @Override
        public void open(org.apache.flink.configuration.Configuration parameters) {
            extractor = new FeatureExtractor();
            extractor.open(getRuntimeContext());
        }

        @Override
        public void processElement(Transaction tx, Context ctx, Collector<float[]> out) throws Exception {
            out.collect(extractor.extract(tx, profile));
            extractor.recordArrival(tx);
        }
    }

    private static KeyedOneInputStreamOperatorTestHarness<String, Transaction, float[]> harness(
            AccountProfile profile) throws Exception {
        KeySelector<Transaction, String> keySelector = Transaction::sourceAccountId;
        var harness = new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(new ExtractFunction(profile)), keySelector, BasicTypeInfo.STRING_TYPE_INFO);
        harness.open();
        return harness;
    }

    private static Transaction transfer(String target, long amount, long minutesAfterBase) {
        Instant eventTime = BASE.plusSeconds(minutesAfterBase * 60);
        Transaction t = new Transaction();
        t.txId = "tx-" + minutesAfterBase;
        t.eventTimestamp = eventTime.toString();
        t.amount = amount;
        t.txnType = "TRANSFER";
        t.counterpartyType = "P2P";
        t.sourceAccount = new Transaction.SourceAccount();
        t.sourceAccount.sourceAccountId = "ACC_1";
        t.sourceAccount.cardType = "Debit";
        t.targetAccount = new Transaction.TargetAccount();
        t.targetAccount.targetAccountId = target;
        t.gpsLat = HANOI_LAT;
        t.gpsLon = HANOI_LON;
        t.ipPrefix = "14.232.208";
        t.behavior = new Transaction.Behavior();
        t.behavior.sessionDuration = 40.0;
        return t;
    }

    private static Transaction creditPayment(String mcc, long amount, long minutesAfterBase) {
        Transaction t = transfer("ACC_99001", amount, minutesAfterBase);
        t.txnType = "PAYMENT";
        t.counterpartyType = "P2M";
        t.sourceAccount.cardType = "Credit";
        t.targetAccount.mcc = mcc;
        return t;
    }

    private static float[] process(KeyedOneInputStreamOperatorTestHarness<String, Transaction, float[]> harness,
                                   Transaction t) throws Exception {
        harness.processElement(t, Instant.parse(t.eventTimestamp).toEpochMilli());
        List<float[]> out = harness.extractOutputValues();
        return out.get(out.size() - 1);
    }

    private static float feature(float[] f, String name) {
        return f[List.of(FeatureExtractor.FEATURE_NAMES).indexOf(name)];
    }

    @Test
    void firstTransaction_hasNoHistory() throws Exception {
        float[] f = process(harness(RETIREE), transfer("ACC_FRIEND", 2_000_000, 0));

        assertEquals(FeatureExtractor.NUM_FEATURES, f.length);
        assertEquals(0f, feature(f, "tx_count_3h"));
        assertTrue(Float.isNaN(feature(f, "time_since_last_tx_sec")));
        assertTrue(Float.isNaN(feature(f, "ip_changed")));
        assertEquals(9f, feature(f, "hour_of_day"), "hour is Vietnam local time");
        assertEquals((float) Math.log1p(2.0), feature(f, "log_amount_ratio_24h"), EPS);
        assertEquals((float) Math.log1p(1.0), feature(f, "log_amount_ratio_7d"), EPS);
        assertEquals((float) Math.log1p(0.5), feature(f, "log_amount_ratio_30d"), EPS);
        assertEquals(0f, feature(f, "is_new_target"), "familiar receiver");
        assertEquals(0f, feature(f, "new_target_ratio"));
        assertEquals(3f, feature(f, "persona_code"), "RETIREE");
        assertEquals(1f, feature(f, "is_p2p"));
        assertTrue(Float.isNaN(feature(f, "target_receiving_3h")), "filled in later from ReceivingWindow");
    }

    @Test
    void history_countsWindowsRepeatReceiversAndChanges() throws Exception {
        var harness = harness(RETIREE);
        process(harness, transfer("ACC_90001", 1_000_000, 0));
        process(harness, transfer("ACC_90001", 1_000_000, 100));   // 1h40 later
        Transaction third = transfer("ACC_90001", 30_000_000, 130);
        third.ipPrefix = "27.72.59";
        third.gpsLat = HANOI_LAT + 0.1;
        float[] f = process(harness, third);

        assertEquals(1f, feature(f, "tx_count_1h"));
        assertEquals(2f, feature(f, "tx_count_3h"));
        assertEquals(1f, feature(f, "same_target_count_1h"));
        assertEquals(30 * 60f, feature(f, "time_since_last_tx_sec"), EPS);
        assertEquals(1f, feature(f, "ip_changed"));
        assertTrue(feature(f, "distance_from_last_km") > 10f);
        assertEquals(1f, feature(f, "is_new_target"), "fraud mule is not familiar");
        assertEquals((float) Math.log1p(15.0), feature(f, "new_target_ratio"), EPS, "big transfer to a stranger");
        assertEquals(0f, feature(f, "retiree_merchant_ratio"), "P2P, not a merchant");
    }

    @Test
    void creditSpend_addsUpCreditMerchantPaymentsOf3h() throws Exception {
        var harness = harness(RETIREE);
        process(harness, creditPayment("5944", 10_000_000, 0));
        process(harness, transfer("ACC_FRIEND", 5_000_000, 20));   // not a credit payment: not counted
        float[] f = process(harness, creditPayment("7995", 20_000_000, 40));

        assertEquals((float) Math.log1p(30_000_000 / 2_000_000.0), feature(f, "credit_spend_ratio_3h"), EPS);
        assertEquals((float) Math.log1p(10.0), feature(f, "risky_merchant_ratio"), EPS);
        assertEquals((float) Math.log1p(10.0), feature(f, "retiree_merchant_ratio"), EPS);
        assertEquals(1f, feature(f, "is_gambling"));
        assertEquals(0f, feature(f, "is_jewelry"));
        assertEquals(1f, feature(f, "is_credit"));
        assertEquals(0f, feature(f, "is_p2p"));
    }

    @Test
    void missingProfile_sendsProfileFeaturesAsNaN() throws Exception {
        float[] f = process(harness(null), transfer("ACC_90001", 30_000_000, 0));

        for (String name : List.of("log_amount_ratio_24h", "log_amount_ratio_7d", "log_amount_ratio_30d",
                "is_new_target", "persona_code", "retiree_merchant_ratio", "new_target_ratio")) {
            assertTrue(Float.isNaN(feature(f, name)), name + " should be NaN without a profile");
        }
        assertEquals(0f, feature(f, "risky_merchant_ratio"), "not a gambling / jewelry merchant");
        assertEquals(0f, feature(f, "credit_spend_ratio_3h"), "not a credit payment");
    }

    @Test
    void ownAccount_isNeverANewTarget() throws Exception {
        Transaction toSelf = transfer("ACC_1", 500_000, 0);
        toSelf.counterpartyType = "ME2ME";
        assertEquals(0f, feature(process(harness(null), toSelf), "is_new_target"));
    }
}
