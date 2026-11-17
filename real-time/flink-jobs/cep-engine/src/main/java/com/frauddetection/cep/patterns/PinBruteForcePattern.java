package com.frauddetection.cep.patterns;

import com.frauddetection.common.model.Transaction;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.utils.ParameterTool;

import java.time.Duration;
import java.time.Instant;

/**
 * ALERT: a transaction with 3+ PIN retries, followed by more transactions from the same account
 * within a 120s window. The retry-heavy transaction arms the pattern; every follow-up inside the
 * window matches (from the 1st one, the first withdrawal after the PIN was cracked).
 */
public class PinBruteForcePattern implements CepPattern {

    private final int minPinRetries;
    private final int followUps;
    private final Duration window;
    // (armed-at event time, follow-up transactions seen since)
    private final ValueState<Tuple2<Long, Integer>> armed;

    public PinBruteForcePattern(RuntimeContext ctx, ParameterTool params) {
        this.minPinRetries = params.getInt("cep.pin-brute-force.min-pin-retries", 3);
        this.followUps     = params.getInt("cep.pin-brute-force.follow-ups", 1);
        this.window        = Duration.ofSeconds(params.getLong("cep.pin-brute-force.window.seconds", 120));
        Duration stateTtl = Duration.ofMinutes(params.getLong("cep.pin-brute-force.state.ttl.minutes", 5));

        ValueStateDescriptor<Tuple2<Long, Integer>> descriptor = new ValueStateDescriptor<>(
                "pin-brute-force-armed",
                TypeInformation.of(new TypeHint<Tuple2<Long, Integer>>() {}));
        descriptor.enableTimeToLive(StateTtlConfig.newBuilder(stateTtl).build());
        this.armed = ctx.getState(descriptor);
    }

    @Override
    public String getName() {
        return "PIN_BRUTE_FORCE";
    }

    @Override
    public boolean matches(Transaction tx) throws Exception {
        long eventTimeMs = Instant.parse(tx.simulationTimestamp).toEpochMilli();

        if (tx.behavioralRaw.pinRetryCount >= minPinRetries) {
            armed.update(Tuple2.of(eventTimeMs, 0));
            return false;
        }

        Tuple2<Long, Integer> state = armed.value();
        if (state == null) {
            return false;
        }
        if (eventTimeMs - state.f0 > window.toMillis()) {
            armed.clear();
            return false;
        }
        int seen = state.f1 + 1;
        armed.update(Tuple2.of(state.f0, seen));
        return seen >= followUps;
    }
}
