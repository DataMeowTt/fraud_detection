package com.frauddetection.cep.patterns;

import com.frauddetection.common.model.Transaction;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.utils.ParameterTool;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * BLOCK: 2+ transfers of 50M - 300M VND from the same account within a 120s window
 * (quickly draining the account to several receivers).
 */
public class RapidFanoutPattern implements CepPattern {

    private final int minTransfers;
    private final long amountMin;
    private final long amountMax;
    private final Duration window;
    // event times of the account's recent transfers inside [amountMin, amountMax]
    private final ListState<Long> recentTransfers;

    public RapidFanoutPattern(RuntimeContext ctx, ParameterTool params) {
        this.minTransfers = params.getInt("cep.rapid-fanout.min-transfers", 2);
        this.amountMin    = params.getLong("cep.rapid-fanout.amount-min", 50_000_000L);
        this.amountMax    = params.getLong("cep.rapid-fanout.amount-max", 300_000_000L);
        this.window       = Duration.ofSeconds(params.getLong("cep.rapid-fanout.window.seconds", 120));
        Duration stateTtl = Duration.ofMinutes(params.getLong("cep.rapid-fanout.state.ttl.minutes", 5));

        ListStateDescriptor<Long> descriptor = new ListStateDescriptor<>("rapid-fanout-recent", Types.LONG);
        descriptor.enableTimeToLive(StateTtlConfig.newBuilder(stateTtl).build());
        this.recentTransfers = ctx.getListState(descriptor);
    }

    @Override
    public String getName() {
        return "RAPID_FANOUT";
    }

    @Override
    public boolean matches(Transaction tx) throws Exception {
        if (tx.amount < amountMin || tx.amount > amountMax) {
            return false;
        }

        long eventTimeMs = Instant.parse(tx.eventTimestamp).toEpochMilli();

        List<Long> recent = new ArrayList<>();
        Iterable<Long> stored = recentTransfers.get();
        if (stored != null) {
            for (Long at : stored) {
                if (eventTimeMs - at <= window.toMillis()) {
                    recent.add(at);
                }
            }
        }
        recent.add(eventTimeMs);
        recentTransfers.update(recent);

        return recent.size() >= minTransfers;
    }
}
