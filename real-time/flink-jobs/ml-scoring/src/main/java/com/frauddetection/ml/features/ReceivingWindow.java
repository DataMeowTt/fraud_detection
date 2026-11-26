package com.frauddetection.ml.features;

import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;

import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * target_receiving_3h: how many P2P transfers the receiver got (from every account) in [t - 3h, t], as in
 * ml-training/notebooks/train_model.ipynb (counted before the current one is added). The caller only passes P2P
 * transfers: an active mule receives ~15 in 3h, an ordinary account ~1.
 * Used on the stream keyed by receiver ("T|<target_account_id>"). Receivings arrive from many source subtasks,
 * so they can be slightly out of order: the event times are kept sorted and counted by range, not by arrival.
 */
public class ReceivingWindow implements Serializable {

    static final long WINDOW_MS = 3 * 3_600_000L;
    // late receivings are still counted if within the watermark's out-of-orderness bound
    static final long LATENESS_MS = 5_000L;

    // event times (ms) of this receiver's transactions, ascending
    private transient ListState<Long> times;

    public void open(RuntimeContext ctx) {
        ListStateDescriptor<Long> desc = new ListStateDescriptor<>("ml.receivingTimes", Long.class);
        desc.enableTimeToLive(StateTtlConfig.newBuilder(Duration.ofHours(6))
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build());
        times = ctx.getListState(desc);
    }

    /** Returns the count in [ts - 3h, ts], then records ts. */
    public int countAndRecord(long ts) throws Exception {
        List<Long> sorted = new ArrayList<>();
        Iterable<Long> stored = times.get();
        if (stored != null) {
            stored.forEach(sorted::add);
        }
        int count = upperBound(sorted, ts) - lowerBound(sorted, ts - WINDOW_MS);

        sorted.add(upperBound(sorted, ts), ts);
        int drop = lowerBound(sorted, sorted.get(sorted.size() - 1) - WINDOW_MS - LATENESS_MS);
        times.update(drop == 0 ? sorted : new ArrayList<>(sorted.subList(drop, sorted.size())));
        return count;
    }

    // first index with value >= key
    private static int lowerBound(List<Long> sorted, long key) {
        int lo = 0, hi = sorted.size();
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            if (sorted.get(mid) < key) lo = mid + 1; else hi = mid;
        }
        return lo;
    }

    // first index with value > key
    private static int upperBound(List<Long> sorted, long key) {
        int lo = 0, hi = sorted.size();
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            if (sorted.get(mid) <= key) lo = mid + 1; else hi = mid;
        }
        return lo;
    }
}
