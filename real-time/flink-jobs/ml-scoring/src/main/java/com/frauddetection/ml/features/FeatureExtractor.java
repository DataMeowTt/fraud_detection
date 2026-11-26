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
import org.apache.flink.api.java.tuple.Tuple4;

import java.io.Serializable;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Builds the model input for one transaction, keyed by source account. Order and definitions match FEATURES in
 * ml-training/notebooks/train_model.ipynb; FraudScorer checks the order against the model file at startup.
 * <ul>
 *   <li>from the transaction: hour, card / merchant type, session behaviour (no is_new_device: the NEW_DEVICE rule
 *       stops those txs before ML, so the model is trained without it)</li>
 *   <li>from Flink state (this account's transactions in the last 3h + its previous transaction): counts,
 *       time / distance / IP change since the previous one, repeat receivers, credit spend</li>
 *   <li>from {@link RedisFeatureStore}: persona, familiar receivers, avg amounts; missing values are sent as NaN</li>
 * </ul>
 * target_receiving_3h (index {@link #TARGET_RECEIVING_3H}) is keyed by receiver, so it is left NaN here and
 * filled in later from {@link ReceivingWindow}, for P2P transfers only (merchants always receive a lot: the count
 * only reflects traffic there, so P2M / ME2ME keep NaN, as in training).
 * Every transaction of the account goes into the state ({@link #recordArrival}), including the ones Rules / CEP
 * decided, as in training.
 */
public class FeatureExtractor implements Serializable {

    public static final String[] FEATURE_NAMES = {
            "tx_count_1h", "tx_count_3h", "hour_of_day",
            "is_credit", "is_gambling",
            "log_amount_ratio_24h", "log_amount_ratio_7d", "log_amount_ratio_30d",
            "time_since_last_tx_sec", "distance_from_last_km", "ip_changed",
            "is_new_target", "same_target_count_1h", "target_receiving_3h",
            "session_duration", "failed_pin_count", "failed_login_count",
            "persona_code", "is_p2p", "is_jewelry",
            "retiree_merchant_ratio", "risky_merchant_ratio", "new_target_ratio", "credit_spend_ratio_3h",
    };
    public static final int NUM_FEATURES = FEATURE_NAMES.length;
    public static final int TARGET_RECEIVING_3H = List.of(FEATURE_NAMES).indexOf("target_receiving_3h");

    static final List<String> PERSONAS = List.of("STUDENT", "EMPLOYEE", "MERCHANT", "RETIREE");
    static final String MCC_GAMBLING   = "7995";
    static final String MCC_JEWELRY    = "5944";
    static final ZoneId LOCAL_TZ       = ZoneId.of("Asia/Ho_Chi_Minh");

    private static final long HOUR_MS = 3_600_000L;
    private static final long WINDOW_MS = 3 * HOUR_MS;

    // (event time ms, amount, target account, credit-card payment to a merchant) of the last 3h
    private transient ListState<Tuple4<Long, Long, String, Boolean>> recentTxs;
    // (event time ms, lat, lon, ip prefix) of the previous transaction
    private transient ValueState<Tuple4<Long, Double, Double, String>> lastTx;

    // recent txs read by extract(), reused by recordArrival() for the same tx to skip a second state read
    private transient Transaction cachedForTx;
    private transient List<Tuple4<Long, Long, String, Boolean>> cachedRecent;

    public void open(RuntimeContext ctx) {
        ListStateDescriptor<Tuple4<Long, Long, String, Boolean>> recentDesc = new ListStateDescriptor<>(
                "ml.recentTxs", TypeInformation.of(new TypeHint<Tuple4<Long, Long, String, Boolean>>() {}));
        recentDesc.enableTimeToLive(ttl(Duration.ofHours(6)));
        recentTxs = ctx.getListState(recentDesc);

        ValueStateDescriptor<Tuple4<Long, Double, Double, String>> lastDesc = new ValueStateDescriptor<>(
                "ml.lastTx", TypeInformation.of(new TypeHint<Tuple4<Long, Double, Double, String>>() {}));
        lastDesc.enableTimeToLive(ttl(Duration.ofDays(30)));
        lastTx = ctx.getState(lastDesc);
    }

    private static StateTtlConfig ttl(Duration duration) {
        return StateTtlConfig.newBuilder(duration)
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build();
    }

    /** profile may be null (not available): its features become NaN. */
    public float[] extract(Transaction tx, AccountProfile profile) throws Exception {
        long ts = eventTimeMs(tx);
        String target = tx.targetAccountId();
        List<Tuple4<Long, Long, String, Boolean>> recent = readRecent(ts);
        cachedForTx  = tx;
        cachedRecent = recent;

        int count1h = 0, sameTarget1h = 0;
        long creditSpend3h = tx.amount;
        for (Tuple4<Long, Long, String, Boolean> e : recent) {
            boolean within1h = e.f0 >= ts - HOUR_MS;
            if (within1h) count1h++;
            if (within1h && Objects.equals(e.f2, target)) sameTarget1h++;
            if (e.f3) creditSpend3h += e.f1;
        }

        Tuple4<Long, Double, Double, String> last = lastTx.value();
        String mcc       = tx.targetAccount == null ? null : tx.targetAccount.mcc;
        boolean isP2p    = "P2P".equals(tx.counterpartyType);
        boolean isP2m    = "P2M".equals(tx.counterpartyType);
        boolean isCredit = tx.sourceAccount != null && "Credit".equals(tx.sourceAccount.cardType);

        float isNewTarget;
        if (target != null && target.equals(tx.sourceAccountId())) {
            isNewTarget = 0f;  // ME2ME: the owner on both sides
        } else if (profile == null || profile.familiarAccounts == null) {
            isNewTarget = Float.NaN;
        } else {
            isNewTarget = profile.familiarAccounts.contains(target) ? 0f : 1f;
        }

        String persona = profile == null ? null : profile.persona;
        int personaIndex = persona == null ? -1 : PERSONAS.indexOf(persona);
        float ratio7d = logRatio(tx.amount, profile == null ? null : profile.avgAmount7d);

        float[] f = new float[NUM_FEATURES];
        Arrays.fill(f, Float.NaN);
        f[0]  = count1h;
        f[1]  = recent.size();
        f[2]  = Instant.ofEpochMilli(ts).atZone(LOCAL_TZ).getHour();
        f[3]  = isCredit ? 1f : 0f;
        f[4]  = MCC_GAMBLING.equals(mcc) ? 1f : 0f;
        f[5]  = logRatio(tx.amount, profile == null ? null : profile.avgAmount24h);
        f[6]  = ratio7d;
        f[7]  = logRatio(tx.amount, profile == null ? null : profile.avgAmount30d);
        if (last != null) {
            f[8]  = (ts - last.f0) / 1000f;
            f[9]  = (float) GeoUtils.haversineKm(last.f1, last.f2, tx.gpsLat, tx.gpsLon);
            f[10] = Objects.equals(tx.ipPrefix, last.f3) ? 0f : 1f;
        }
        f[11] = isNewTarget;
        f[12] = sameTarget1h;
        // f[13] target_receiving_3h: set later for P2P transfers only (see class doc)
        if (tx.behavior != null) {
            f[14] = (float) tx.behavior.sessionDuration;
            f[15] = tx.behavior.failedPinCount;
            f[16] = tx.behavior.failedLoginCount;
        }
        if (personaIndex >= 0) f[17] = personaIndex;
        f[18] = isP2p ? 1f : 0f;
        f[19] = MCC_JEWELRY.equals(mcc) ? 1f : 0f;
        // relationship features: the 7d amount ratio, kept only in a suspicious context, 0 otherwise
        if (persona != null) f[20] = "RETIREE".equals(persona) && isP2m ? ratio7d : 0f;
        f[21] = MCC_GAMBLING.equals(mcc) || MCC_JEWELRY.equals(mcc) ? ratio7d : 0f;
        f[22] = isP2p ? (Float.isNaN(isNewTarget) ? Float.NaN : isNewTarget == 1f ? ratio7d : 0f) : 0f;
        f[23] = isCredit && isP2m ? logRatio(creditSpend3h, profile == null ? null : profile.avgAmount7d) : 0f;
        return f;
    }

    /** Adds the transaction to the account's state. Call it for every transaction, after extract() if scored. */
    public void recordArrival(Transaction tx) throws Exception {
        long ts = eventTimeMs(tx);
        List<Tuple4<Long, Long, String, Boolean>> recent = cachedForTx == tx ? cachedRecent : readRecent(ts);
        cachedForTx  = null;
        cachedRecent = null;

        boolean creditP2m = "P2M".equals(tx.counterpartyType)
                && tx.sourceAccount != null && "Credit".equals(tx.sourceAccount.cardType);
        List<Tuple4<Long, Long, String, Boolean>> kept = new ArrayList<>(recent);
        kept.add(Tuple4.of(ts, tx.amount, tx.targetAccountId(), creditP2m));
        recentTxs.update(kept);
        lastTx.update(Tuple4.of(ts, tx.gpsLat, tx.gpsLon, tx.ipPrefix));
    }

    // the account's transactions in [ts - 3h, ts]
    private List<Tuple4<Long, Long, String, Boolean>> readRecent(long ts) throws Exception {
        List<Tuple4<Long, Long, String, Boolean>> recent = new ArrayList<>();
        Iterable<Tuple4<Long, Long, String, Boolean>> stored = recentTxs.get();
        if (stored != null) {
            for (Tuple4<Long, Long, String, Boolean> e : stored) {
                if (e.f0 >= ts - WINDOW_MS) recent.add(e);
            }
        }
        return recent;
    }

    private static float logRatio(long amount, Double avg) {
        return avg == null || avg <= 0 ? Float.NaN : (float) Math.log1p(amount / avg);
    }

    private static long eventTimeMs(Transaction tx) {
        return Instant.parse(tx.eventTimestamp).toEpochMilli();
    }
}
