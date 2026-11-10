package com.frauddetection.ml.features;

import com.frauddetection.common.model.Transaction;
import com.frauddetection.common.util.GeoUtils;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple4;

import java.io.Serializable;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

/**
 * Feature order must match FEATURES in services/ml-training/train.py:
 * amount, hour_of_day, avg_amount_24h, log_amount_ratio_24h, tx_count_1h, tx_count_3h,
 * time_since_last_tx_sec, distance_from_last_km, pin_retry_count, session_duration_sec,
 * is_rooted_jailbroken
 */
public class FeatureExtractor implements Serializable {

    public static final int NUM_FEATURES = 11;

    private transient ListState<Tuple4<String, Long, Long, Boolean>> txHistory;
    private transient ValueState<Tuple2<Double, Double>> lastLocation;
    private transient Transaction cachedForTx;
    private transient List<Tuple4<String, Long, Long, Boolean>> cachedHistory;

    public void open(RuntimeContext ctx) throws Exception {
        StateTtlConfig ttl = StateTtlConfig.newBuilder(Duration.ofHours(24))
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build();

        ListStateDescriptor<Tuple4<String, Long, Long, Boolean>> histDesc = new ListStateDescriptor<>(
                "ml.txHistory",
                TypeInformation.of(new TypeHint<Tuple4<String, Long, Long, Boolean>>() {})
        );
        histDesc.enableTimeToLive(ttl);
        txHistory = ctx.getListState(histDesc);

        ValueStateDescriptor<Tuple2<Double, Double>> locDesc = new ValueStateDescriptor<>(
                "ml.lastLocation",
                TypeInformation.of(new TypeHint<Tuple2<Double, Double>>() {})
        );
        locDesc.enableTimeToLive(ttl);
        lastLocation = ctx.getState(locDesc);
    }

    public float[] extract(Transaction tx) throws Exception {
        long currentTs = Instant.parse(tx.simulationTimestamp).toEpochMilli();

        float amount    = (float) tx.amount;
        float hourOfDay = (float) Instant.ofEpochMilli(currentTs).atZone(ZoneOffset.UTC).getHour();

        Tuple2<Double, Double> last = lastLocation.value();
        float distanceFromLast = last == null ? 0.0f
                : (float) GeoUtils.haversineKm(last.f0, last.f1, tx.location.lat, tx.location.lon);

        List<Tuple4<String, Long, Long, Boolean>> history = new ArrayList<>();
        Iterable<Tuple4<String, Long, Long, Boolean>> stored = txHistory.get();
        if (stored != null) {
            for (Tuple4<String, Long, Long, Boolean> e : stored) history.add(e);
        }
        cachedForTx   = tx;
        cachedHistory = history;

        long cutoff24h = currentTs - 24L * 3_600_000;
        long cutoff3h  = currentTs -  3L * 3_600_000;
        long cutoff1h  = currentTs -       3_600_000;

        double sumAmounts = 0;
        int    count24h   = 0;
        int    count3h    = 0;
        int    count1h    = 0;
        long   lastTs     = 0;

        for (Tuple4<String, Long, Long, Boolean> e : history) {
            if (e.f1 >= cutoff24h && e.f3) { sumAmounts += e.f2; count24h++; }
            if (e.f1 >= cutoff3h)    count3h++;
            if (e.f1 >= cutoff1h)    count1h++;
            if (e.f1 > lastTs)       lastTs = e.f1;
        }

        float avg24h         = count24h > 0 ? (float) (sumAmounts / count24h) : amount;
        float logAmountRatio = avg24h   > 0 ? (float) Math.log1p(amount / avg24h) : (float) Math.log1p(1.0);
        float timeSince      = lastTs   > 0 ? (float) ((currentTs - lastTs) / 1000.0) : 0.0f;

        return new float[]{
                amount, hourOfDay, avg24h, logAmountRatio, (float) count1h, (float) count3h, timeSince,
                distanceFromLast,
                (float) tx.behavioralRaw.pinRetryCount,
                (float) tx.behavioralRaw.sessionDurationSec,
                tx.device.isRootedJailbroken ? 1.0f : 0.0f,
        };
    }

    public void recordArrival(Transaction tx) throws Exception {
        long currentTs = Instant.parse(tx.simulationTimestamp).toEpochMilli();
        long cutoff24h = currentTs - 24L * 3_600_000;

        List<Tuple4<String, Long, Long, Boolean>> stored;
        if (cachedForTx == tx) {
            stored = cachedHistory;
        } else {
            stored = new ArrayList<>();
            Iterable<Tuple4<String, Long, Long, Boolean>> fetched = txHistory.get();
            if (fetched != null) {
                for (Tuple4<String, Long, Long, Boolean> e : fetched) stored.add(e);
            }
        }
        cachedForTx   = null;
        cachedHistory = null;

        List<Tuple4<String, Long, Long, Boolean>> kept = new ArrayList<>();
        for (Tuple4<String, Long, Long, Boolean> e : stored) {
            if (e.f1 >= cutoff24h) kept.add(e);
        }
        kept.add(Tuple4.of(tx.txId, currentTs, tx.amount, true));
        txHistory.update(kept);

        lastLocation.update(Tuple2.of(tx.location.lat, tx.location.lon));
    }

    public void finalizeAvgFlag(Transaction tx, boolean includeInAvg) throws Exception {
        if (includeInAvg) {
            return;
        }

        List<Tuple4<String, Long, Long, Boolean>> stored = new ArrayList<>();
        Iterable<Tuple4<String, Long, Long, Boolean>> fetched = txHistory.get();
        if (fetched != null) {
            for (Tuple4<String, Long, Long, Boolean> e : fetched) stored.add(e);
        }

        for (int i = 0; i < stored.size(); i++) {
            Tuple4<String, Long, Long, Boolean> e = stored.get(i);
            if (e.f0.equals(tx.txId)) {
                stored.set(i, Tuple4.of(e.f0, e.f1, e.f2, false));
                txHistory.update(stored);
                return;
            }
        }
    }

    public void update(Transaction tx, boolean includeInAvg) throws Exception {
        recordArrival(tx);
        finalizeAvgFlag(tx, includeInAvg);
    }
}
