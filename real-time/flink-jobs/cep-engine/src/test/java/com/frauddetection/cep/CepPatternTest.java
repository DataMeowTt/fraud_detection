package com.frauddetection.cep;

import com.frauddetection.cep.patterns.CepPattern;
import com.frauddetection.cep.patterns.ImpossibleTravelPattern;
import com.frauddetection.cep.patterns.PinBruteForcePattern;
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
        KeySelector<Transaction, String> keySelector = tx -> tx.sourceAccountId;
        KeyedOneInputStreamOperatorTestHarness<String, Transaction, Boolean> harness =
                new KeyedOneInputStreamOperatorTestHarness<>(
                        new KeyedProcessOperator<>(new PatternHarnessFunction(factory)),
                        keySelector,
                        BasicTypeInfo.STRING_TYPE_INFO);
        harness.open();
        return harness;
    }

    private static Transaction tx(String source, String target, long amount, double lat, double lon,
                                  int pinRetries, Instant eventTime) {
        Transaction t = new Transaction();
        t.txId = source + "-" + eventTime.toEpochMilli();
        t.sourceAccountId = source;
        t.targetAccountId = target;
        t.amount = amount;
        t.simulationTimestamp = eventTime.toString();
        t.location = new Transaction.Location();
        t.location.lat = lat;
        t.location.lon = lon;
        t.behavioralRaw = new Transaction.BehavioralRaw();
        t.behavioralRaw.pinRetryCount = pinRetries;
        return t;
    }

    private static Transaction at(String source, double lat, double lon, Instant eventTime) {
        return tx(source, "ACC_00999", 500_000L, lat, lon, 0, eventTime);
    }

    private static Transaction transfer(String source, String target, long amount, Instant eventTime) {
        return tx(source, target, amount, HANOI_LAT, HANOI_LON, 0, eventTime);
    }

    private static Transaction withPinRetries(String source, int pinRetries, Instant eventTime) {
        return tx(source, "ACC_00999", 500_000L, HANOI_LAT, HANOI_LON, pinRetries, eventTime);
    }

    private static void process(KeyedOneInputStreamOperatorTestHarness<String, Transaction, Boolean> harness,
                                Transaction t) throws Exception {
        harness.processElement(t, Instant.parse(t.simulationTimestamp).toEpochMilli());
    }

    private static boolean lastResult(KeyedOneInputStreamOperatorTestHarness<String, Transaction, Boolean> harness) {
        List<Boolean> results = harness.extractOutputValues();
        return results.get(results.size() - 1);
    }

    @Test
    void impossibleTravel_triggersWhenSpeedExceedsThreshold() throws Exception {
        var harness = newHarness(ImpossibleTravelPattern::new);
        Instant base = Instant.parse("2026-01-01T00:00:00Z");

        process(harness, at("ACC1", HANOI_LAT, HANOI_LON, base));
        assertFalse(lastResult(harness), "first tx has no previous location");

        // Hanoi -> HCM City is ~1,150 km; 30 min apart is ~2,300 km/h
        process(harness, at("ACC1", HCM_LAT, HCM_LON, base.plusSeconds(1800)));
        assertTrue(lastResult(harness), "1,150 km in 30 min must trigger");
    }

    @Test
    void impossibleTravel_doesNotTriggerWhenSpeedIsPlausible() throws Exception {
        var harness = newHarness(ImpossibleTravelPattern::new);
        Instant base = Instant.parse("2026-01-01T00:00:00Z");

        process(harness, at("ACC1", HANOI_LAT, HANOI_LON, base));
        // same ~1,150 km, but 3h later is ~380 km/h (a flight)
        process(harness, at("ACC1", HCM_LAT, HCM_LON, base.plusSeconds(3 * 3600)));
        assertFalse(lastResult(harness), "plausible travel speed must not trigger");
    }

    @Test
    void impossibleTravel_ignoresGpsJitterBelowMinDistance() throws Exception {
        var harness = newHarness(ImpossibleTravelPattern::new);
        Instant base = Instant.parse("2026-01-01T00:00:00Z");

        process(harness, at("ACC1", HANOI_LAT, HANOI_LON, base));
        // ~1.5 km jitter 1s later would be ~5,000 km/h, but is below the 10 km floor
        process(harness, at("ACC1", HANOI_LAT + 0.01, HANOI_LON + 0.01, base.plusSeconds(1)));
        assertFalse(lastResult(harness), "short GPS jitter must not trigger");
    }

    @Test
    void impossibleTravel_comparesAgainstMostRecentLocation() throws Exception {
        var harness = newHarness(ImpossibleTravelPattern::new);
        Instant base = Instant.parse("2026-01-01T00:00:00Z");

        process(harness, at("ACC1", HANOI_LAT, HANOI_LON, base));
        process(harness, at("ACC1", HCM_LAT, HCM_LON, base.plusSeconds(3 * 3600)));
        process(harness, at("ACC1", HCM_LAT + 0.01, HCM_LON, base.plusSeconds(3 * 3600 + 60)));
        assertFalse(lastResult(harness), "3rd tx is next to the 2nd one, the earlier Hanoi tx no longer counts");
    }

    @Test
    void impossibleTravel_isIsolatedPerAccount() throws Exception {
        var harness = newHarness(ImpossibleTravelPattern::new);
        Instant base = Instant.parse("2026-01-01T00:00:00Z");

        process(harness, at("ACC1", HANOI_LAT, HANOI_LON, base));
        process(harness, at("ACC2", HCM_LAT, HCM_LON, base.plusSeconds(60)));
        assertFalse(lastResult(harness), "ACC2's first tx must not be compared with ACC1's location");
    }

    @Test
    void rapidFanout_triggersOnSecondDistinctTargetWithinWindow() throws Exception {
        var harness = newHarness(RapidFanoutPattern::new);
        Instant base = Instant.parse("2026-01-01T00:00:00Z");

        process(harness, transfer("ACC1", "ACC_00001", 150_000_000L, base));
        assertFalse(lastResult(harness), "a single target must not trigger");

        process(harness, transfer("ACC1", "ACC_00002", 150_000_000L, base.plusSeconds(30)));
        assertTrue(lastResult(harness), "2nd distinct target within window must trigger");
    }

    @Test
    void rapidFanout_doesNotTriggerOnRepeatedSameTarget() throws Exception {
        var harness = newHarness(RapidFanoutPattern::new);
        Instant base = Instant.parse("2026-01-01T00:00:00Z");

        for (int i = 0; i < 5; i++) {
            process(harness, transfer("ACC1", "ACC_00001", 150_000_000L, base.plusSeconds(i * 10L)));
            assertFalse(lastResult(harness), "repeated transfers to one target must never trigger");
        }
    }

    @Test
    void rapidFanout_ignoresTransfersBelowAmountThreshold() throws Exception {
        var harness = newHarness(RapidFanoutPattern::new);
        Instant base = Instant.parse("2026-01-01T00:00:00Z");

        for (int i = 0; i < 5; i++) {
            process(harness, transfer("ACC1", "ACC_0000" + i, 50_000_000L, base.plusSeconds(i * 10L)));
            assertFalse(lastResult(harness), "amount below threshold must never count");
        }
    }

    @Test
    void rapidFanout_doesNotTriggerWhenSpreadOutsideWindow() throws Exception {
        var harness = newHarness(RapidFanoutPattern::new);
        Instant base = Instant.parse("2026-01-01T00:00:00Z");

        process(harness, transfer("ACC1", "ACC_00001", 150_000_000L, base));
        process(harness, transfer("ACC1", "ACC_00002", 150_000_000L, base.plusSeconds(150)));
        assertFalse(lastResult(harness), "1st transfer fell outside the 120s window");
    }

    @Test
    void pinBruteForce_triggersOnSecondFollowUpAfterHighPinRetries() throws Exception {
        var harness = newHarness(PinBruteForcePattern::new);
        Instant base = Instant.parse("2026-01-01T00:00:00Z");

        process(harness, withPinRetries("ACC1", 4, base));
        assertFalse(lastResult(harness), "the retry-heavy tx only arms the pattern");
        process(harness, withPinRetries("ACC1", 0, base.plusSeconds(10)));
        assertFalse(lastResult(harness), "1st follow-up must not trigger yet");
        process(harness, withPinRetries("ACC1", 0, base.plusSeconds(20)));
        assertTrue(lastResult(harness), "2nd follow-up within window must trigger");
        process(harness, withPinRetries("ACC1", 0, base.plusSeconds(30)));
        assertTrue(lastResult(harness), "every later follow-up within window must trigger");
    }

    @Test
    void pinBruteForce_ignoresTransactionsWithoutHighPinRetries() throws Exception {
        var harness = newHarness(PinBruteForcePattern::new);
        Instant base = Instant.parse("2026-01-01T00:00:00Z");

        for (int i = 0; i < 5; i++) {
            process(harness, withPinRetries("ACC1", 2, base.plusSeconds(i * 5L)));
            assertFalse(lastResult(harness), "pin retries below threshold must never arm the pattern");
        }
    }

    @Test
    void pinBruteForce_doesNotTriggerWhenFollowUpsAreOutsideWindow() throws Exception {
        var harness = newHarness(PinBruteForcePattern::new);
        Instant base = Instant.parse("2026-01-01T00:00:00Z");

        process(harness, withPinRetries("ACC1", 3, base));
        process(harness, withPinRetries("ACC1", 0, base.plusSeconds(60)));
        process(harness, withPinRetries("ACC1", 0, base.plusSeconds(150)));
        assertFalse(lastResult(harness), "2nd follow-up came after the 120s window closed");
    }

    @Test
    void pinBruteForce_isIsolatedPerAccount() throws Exception {
        var harness = newHarness(PinBruteForcePattern::new);
        Instant base = Instant.parse("2026-01-01T00:00:00Z");

        process(harness, withPinRetries("ACC1", 4, base));
        process(harness, withPinRetries("ACC2", 0, base.plusSeconds(10)));
        process(harness, withPinRetries("ACC2", 0, base.plusSeconds(20)));
        assertFalse(lastResult(harness), "ACC2 must not be affected by ACC1's PIN retries");
    }
}
