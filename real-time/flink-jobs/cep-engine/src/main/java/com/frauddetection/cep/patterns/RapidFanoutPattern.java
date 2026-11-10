package com.frauddetection.cep.patterns;

import com.frauddetection.common.model.Transaction;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.utils.ParameterTool;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * BLOCK: transfers of at least 100,000,000 VND from the same account to 2+ distinct target
 * accounts within a 120s window.
 */
public class RapidFanoutPattern implements CepPattern {

    private final int distinctTargets;
    private final long amountMin;
    private final Duration window;
    private final ListState<Tuple2<Long, String>> recentTransfers;

    public RapidFanoutPattern(RuntimeContext ctx, ParameterTool params) {
        this.distinctTargets = params.getInt("cep.rapid-fanout.distinct-targets", 2);
        this.amountMin       = params.getLong("cep.rapid-fanout.amount-min", 100_000_000L);
        this.window          = Duration.ofSeconds(params.getLong("cep.rapid-fanout.window.seconds", 120));
        Duration stateTtl = Duration.ofMinutes(params.getLong("cep.rapid-fanout.state.ttl.minutes", 5));

        ListStateDescriptor<Tuple2<Long, String>> descriptor = new ListStateDescriptor<>(
                "rapid-fanout-recent",
                TypeInformation.of(new TypeHint<Tuple2<Long, String>>() {}));
        descriptor.enableTimeToLive(StateTtlConfig.newBuilder(stateTtl).build());
        this.recentTransfers = ctx.getListState(descriptor);
    }

    @Override
    public String getName() {
        return "RAPID_FANOUT";
    }

    @Override
    public boolean matches(Transaction tx) throws Exception {
        if (tx.amount < amountMin) {
            return false;
        }

        long eventTimeMs = Instant.parse(tx.simulationTimestamp).toEpochMilli();

        List<Tuple2<Long, String>> recent = new ArrayList<>();
        Iterable<Tuple2<Long, String>> stored = recentTransfers.get();
        if (stored != null) {
            for (Tuple2<Long, String> entry : stored) {
                if (eventTimeMs - entry.f0 <= window.toMillis()) {
                    recent.add(entry);
                }
            }
        }
        recent.add(Tuple2.of(eventTimeMs, tx.targetAccountId));
        recentTransfers.update(recent);

        Set<String> targets = new HashSet<>();
        for (Tuple2<Long, String> entry : recent) {
            targets.add(entry.f1);
        }
        return targets.size() >= distinctTargets;
    }
}
