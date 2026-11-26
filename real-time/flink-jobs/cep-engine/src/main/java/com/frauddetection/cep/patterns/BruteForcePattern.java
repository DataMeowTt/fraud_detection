package com.frauddetection.cep.patterns;

import com.frauddetection.common.model.Transaction;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.utils.ParameterTool;

import java.time.Duration;
import java.time.Instant;

/**
 * BLOCK: a transaction with 3+ failed logins or 3+ failed PINs arms the pattern; a later transaction
 * within the window that moves >= 20M VND matches.
 */
public class BruteForcePattern implements CepPattern {

    private final int minFails;
    private final long bigAmount;
    private final Duration window;
    // event time of the latest failed-credentials transaction
    private final ValueState<Long> armedAt;

    public BruteForcePattern(RuntimeContext ctx, ParameterTool params) {
        this.minFails  = params.getInt("cep.brute-force.min-fails", 3);
        this.bigAmount = params.getLong("cep.brute-force.big-amount", 20_000_000L);
        this.window    = Duration.ofSeconds(params.getLong("cep.brute-force.window.seconds", 300));
        Duration stateTtl = Duration.ofMinutes(params.getLong("cep.brute-force.state.ttl.minutes", 10));

        ValueStateDescriptor<Long> descriptor = new ValueStateDescriptor<>("brute-force-armed-at", Types.LONG);
        descriptor.enableTimeToLive(StateTtlConfig.newBuilder(stateTtl).build());
        this.armedAt = ctx.getState(descriptor);
    }

    @Override
    public String getName() {
        return "BRUTE_FORCE";
    }

    @Override
    public boolean matches(Transaction tx) throws Exception {
        long eventTimeMs = Instant.parse(tx.eventTimestamp).toEpochMilli();

        if (tx.behavior.failedLoginCount >= minFails || tx.behavior.failedPinCount >= minFails) {
            armedAt.update(eventTimeMs);
            return false;
        }

        Long armed = armedAt.value();
        if (armed == null) {
            return false;
        }
        if (eventTimeMs - armed > window.toMillis()) {
            armedAt.clear();
            return false;
        }
        return tx.amount >= bigAmount;
    }
}
