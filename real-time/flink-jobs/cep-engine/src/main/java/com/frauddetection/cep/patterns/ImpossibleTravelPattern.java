package com.frauddetection.cep.patterns;

import com.frauddetection.common.model.Transaction;
import com.frauddetection.common.util.GeoUtils;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.utils.ParameterTool;

import java.time.Duration;
import java.time.Instant;

/**
 * BLOCK: the implied travel speed from the account's previous transaction location exceeds
 * 900 km/h. Jumps shorter than 10 km are ignored so GPS jitter between back-to-back
 * transactions can't produce an absurd speed on its own.
 */
public class ImpossibleTravelPattern implements CepPattern {

    private final double maxSpeedKmh;
    private final double minDistanceKm;
    private final ValueState<Tuple3<Long, Double, Double>> lastLocation;

    public ImpossibleTravelPattern(RuntimeContext ctx, ParameterTool params) {
        this.maxSpeedKmh   = params.getDouble("cep.impossible-travel.max-speed-kmh", 900.0);
        this.minDistanceKm = params.getDouble("cep.impossible-travel.min-distance-km", 10.0);
        Duration stateTtl = Duration.ofMinutes(params.getLong("cep.impossible-travel.state.ttl.minutes", 30));

        ValueStateDescriptor<Tuple3<Long, Double, Double>> descriptor = new ValueStateDescriptor<>(
                "impossible-travel-last-location",
                TypeInformation.of(new TypeHint<Tuple3<Long, Double, Double>>() {}));
        descriptor.enableTimeToLive(StateTtlConfig.newBuilder(stateTtl).build());
        this.lastLocation = ctx.getState(descriptor);
    }

    @Override
    public String getName() {
        return "IMPOSSIBLE_TRAVEL";
    }

    @Override
    public boolean matches(Transaction tx) throws Exception {
        long eventTimeMs = Instant.parse(tx.simulationTimestamp).toEpochMilli();
        Tuple3<Long, Double, Double> last = lastLocation.value();
        lastLocation.update(Tuple3.of(eventTimeMs, tx.location.lat, tx.location.lon));

        if (last == null) {
            return false;
        }
        double distanceKm = GeoUtils.haversineKm(last.f1, last.f2, tx.location.lat, tx.location.lon);
        if (distanceKm < minDistanceKm) {
            return false;
        }
        double hours = Math.abs(eventTimeMs - last.f0) / 3_600_000.0;
        return hours == 0 || distanceKm / hours > maxSpeedKmh;
    }
}
