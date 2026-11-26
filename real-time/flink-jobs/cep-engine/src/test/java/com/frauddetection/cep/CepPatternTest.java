package com.frauddetection.cep;

import com.frauddetection.cep.patterns.BlacklistedTargetPattern;
import com.frauddetection.cep.patterns.BruteForcePattern;
import com.frauddetection.cep.patterns.CepPattern;
import com.frauddetection.cep.patterns.ImpossibleTravelPattern;
import com.frauddetection.cep.patterns.RapidFanoutPattern;
import com.frauddetection.common.model.Transaction;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CepPatternTest {

    private static final ParameterTool EMPTY_PARAMS = ParameterTool.fromMap(Map.of());
    private static final Instant BASE = Instant.parse("2026-01-01T00:00:00Z");

    private static final double HANOI_LAT = 21.0285;
    private static final double HANOI_LON = 105.8542;
    private static final double HCM_LAT   = 10.7626;
    private static final double HCM_LON   = 106.6602;

    private static class PatternHarnessFunction extends KeyedProcessFunction<String, Transaction, Boolean> {

        private final BiFunction<RuntimeContext, ParameterTool, CepPattern> factory;
        private transient CepPattern pattern;

        PatternHarnessFunction(BiFunction<RuntimeContext, ParameterTool, CepPattern> factory) {
            this.factory = factory;
        }

        @Override
        public void open(org.apache.flink.configuration.Configuration parameters) {
            pattern = factory.apply(getRuntimeContext(), EMPTY_PARAMS);
        }

        @Override
        public void processElement(Transaction tx, Context ctx, Collector<Boolean> out) throws Exception {
            out.collect(pattern.matches(tx));
        }
    }

    private static KeyedOneInputStreamOperatorTestHarness<String, Transaction, Boolean> newHarness(
            BiFunction<RuntimeContext, ParameterTool, CepPattern> factory) throws Exception {
        KeySelector<Transaction, String> keySelector = Transaction::sourceAccountId;
        KeyedOneInputStreamOperatorTestHarness<String, Transaction, Boolean> harness =
                new KeyedOneInputStreamOperatorTestHarness<>(
                        new KeyedProcessOperator<>(new PatternHarnessFunction(factory)),
                        keySelector,
                        BasicTypeInfo.STRING_TYPE_INFO);
        harness.open();
        return harness;
    }

    private static Transaction tx(String source, long amount, long secondsAfterBase) {
        Instant eventTime = BASE.plusSeconds(secondsAfterBase);
        Transaction t = new Transaction();
        t.txId = source + "-" + eventTime.toEpochMilli();
        t.eventTimestamp = eventTime.toString();
        t.amount = amount;
        t.txnType = "TRANSFER";
        t.counterpartyType = "P2P";
        t.sourceAccount = new Transaction.SourceAccount();
        t.sourceAccount.sourceAccountId = source;
        t.targetAccount = new Transaction.TargetAccount();
        t.targetAccount.targetAccountId = "ACC_00999";
        t.gpsLat = HANOI_LAT;
        t.gpsLon = HANOI_LON;
        t.behavior = new Transaction.Behavior();
        t.behavior.sessionDuration = 40.0;
        return t;
    }

    private static Transaction at(String source, double lat, double lon, long secondsAfterBase) {
        Transaction t = tx(source, 500_000L, secondsAfterBase);
        t.gpsLat = lat;
        t.gpsLon = lon;
        return t;
    }

    private static boolean process(KeyedOneInputStreamOperatorTestHarness<String, Transaction, Boolean> harness,
                                   Transaction t) throws Exception {
        harness.processElement(t, Instant.parse(t.eventTimestamp).toEpochMilli());
        List<Boolean> results = harness.extractOutputValues();
        return results.get(results.size() - 1);
    }

    // ── BLACKLISTED_TARGET ──

    @Test
    void blacklistedTarget_matchesBlPrefixOnly() throws Exception {
        var harness = newHarness((ctx, params) -> new BlacklistedTargetPattern(params));
        Transaction toMule = tx("ACC1", 500_000L, 0);
        toMule.targetAccount.targetAccountId = "BL_ACC_01234";
        assertTrue(process(harness, toMule));
        assertFalse(process(harness, tx("ACC1", 500_000L, 10)), "a normal receiver must not match");
    }

    // ── IMPOSSIBLE_TRAVEL ──

    @Test
    void impossibleTravel_triggersWhenSpeedExceedsThreshold() throws Exception {
        var harness = newHarness(ImpossibleTravelPattern::new);
        assertFalse(process(harness, at("ACC1", HANOI_LAT, HANOI_LON, 0)), "first tx has no previous location");
        // Hanoi -> HCM City is ~1,150 km; 30 min apart is ~2,300 km/h
        assertTrue(process(harness, at("ACC1", HCM_LAT, HCM_LON, 1800)));
    }

    @Test
    void impossibleTravel_doesNotTriggerWhenSpeedIsPlausible() throws Exception {
        var harness = newHarness(ImpossibleTravelPattern::new);
        process(harness, at("ACC1", HANOI_LAT, HANOI_LON, 0));
        // same ~1,150 km, 3h later is ~380 km/h (a flight)
        assertFalse(process(harness, at("ACC1", HCM_LAT, HCM_LON, 3 * 3600)));
    }

    @Test
    void impossibleTravel_ignoresGpsJitterBelowMinDistance() throws Exception {
        var harness = newHarness(ImpossibleTravelPattern::new);
        process(harness, at("ACC1", HANOI_LAT, HANOI_LON, 0));
        assertFalse(process(harness, at("ACC1", HANOI_LAT + 0.01, HANOI_LON + 0.01, 1)));
    }

    @Test
    void impossibleTravel_isIsolatedPerAccount() throws Exception {
        var harness = newHarness(ImpossibleTravelPattern::new);
        process(harness, at("ACC1", HANOI_LAT, HANOI_LON, 0));
        assertFalse(process(harness, at("ACC2", HCM_LAT, HCM_LON, 60)));
    }

    // ── RAPID_FANOUT ──

    @Test
    void rapidFanout_triggersOnSecondTransferInRangeWithinWindow() throws Exception {
        var harness = newHarness(RapidFanoutPattern::new);
        assertFalse(process(harness, tx("ACC1", 60_000_000L, 0)), "a single large transfer must not trigger");
        assertTrue(process(harness, tx("ACC1", 250_000_000L, 30)));
    }

    @Test
    void rapidFanout_ignoresAmountsOutsideRange() throws Exception {
        var harness = newHarness(RapidFanoutPattern::new);
        for (int i = 0; i < 3; i++) {
            assertFalse(process(harness, tx("ACC1", 45_000_000L, i * 10L)), "below 50M never counts");
        }
        for (int i = 3; i < 6; i++) {
            assertFalse(process(harness, tx("ACC1", 400_000_000L, i * 10L)), "above 300M never counts");
        }
    }

    @Test
    void rapidFanout_doesNotTriggerWhenSpreadOutsideWindow() throws Exception {
        var harness = newHarness(RapidFanoutPattern::new);
        process(harness, tx("ACC1", 100_000_000L, 0));
        assertFalse(process(harness, tx("ACC1", 100_000_000L, 150)), "1st transfer fell outside the 120s window");
    }

    // ── BRUTE_FORCE ──

    private static Transaction failedAttempts(String source, int failedLogins, int failedPins, long seconds) {
        Transaction t = tx(source, 50_000L, seconds);
        t.behavior.failedLoginCount = failedLogins;
        t.behavior.failedPinCount = failedPins;
        return t;
    }

    @Test
    void bruteForce_failedLoginsThenBigTransfer() throws Exception {
        var harness = newHarness(BruteForcePattern::new);
        assertFalse(process(harness, failedAttempts("ACC1", 3, 0, 0)), "the failed-login tx only arms the pattern");
        assertTrue(process(harness, tx("ACC1", 20_000_000L, 60)), ">= 20M after the failures must trigger");
    }

    @Test
    void bruteForce_failedPinsThenBigTransfer() throws Exception {
        var harness = newHarness(BruteForcePattern::new);
        process(harness, failedAttempts("ACC1", 0, 4, 0));
        assertTrue(process(harness, tx("ACC1", 35_000_000L, 90)), "failed PINs arm the pattern too");
    }

    @Test
    void bruteForce_smallTransferAfterFailures_doesNotTrigger() throws Exception {
        var harness = newHarness(BruteForcePattern::new);
        process(harness, failedAttempts("ACC1", 3, 0, 0));
        assertFalse(process(harness, tx("ACC1", 1_000_000L, 60)));
    }

    @Test
    void bruteForce_fewerThanThreeFailures_neverArms() throws Exception {
        var harness = newHarness(BruteForcePattern::new);
        process(harness, failedAttempts("ACC1", 2, 2, 0));
        assertFalse(process(harness, tx("ACC1", 50_000_000L, 60)));
    }

    @Test
    void bruteForce_followUpAfterWindow_doesNotTrigger() throws Exception {
        var harness = newHarness(BruteForcePattern::new);
        process(harness, failedAttempts("ACC1", 3, 0, 0));
        assertFalse(process(harness, tx("ACC1", 50_000_000L, 301)));
    }

    @Test
    void bruteForce_isIsolatedPerAccount() throws Exception {
        var harness = newHarness(BruteForcePattern::new);
        process(harness, failedAttempts("ACC1", 5, 0, 0));
        assertFalse(process(harness, tx("ACC2", 50_000_000L, 10)));
    }
}
