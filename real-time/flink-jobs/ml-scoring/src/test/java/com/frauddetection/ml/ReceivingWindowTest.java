package com.frauddetection.ml;

import com.frauddetection.ml.features.ReceivingWindow;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.Test;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ReceivingWindowTest {

    private static final long MIN = 60_000L;
    private static final long HOUR = 60 * MIN;

    // input: (receiver, event time ms); output: the count before recording
    private static class CountFunction extends KeyedProcessFunction<String, Tuple2<String, Long>, Integer> {
        private transient ReceivingWindow window;

        @Override
        public void open(org.apache.flink.configuration.Configuration parameters) {
            window = new ReceivingWindow();
            window.open(getRuntimeContext());
        }

        @Override
        public void processElement(Tuple2<String, Long> in, Context ctx, Collector<Integer> out) throws Exception {
            out.collect(window.countAndRecord(in.f1));
        }
    }

    private static KeyedOneInputStreamOperatorTestHarness<String, Tuple2<String, Long>, Integer> harness()
            throws Exception {
        KeySelector<Tuple2<String, Long>, String> key = t -> t.f0;
        var harness = new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(new CountFunction()), key, BasicTypeInfo.STRING_TYPE_INFO);
        harness.open();
        return harness;
    }

    private static int count(KeyedOneInputStreamOperatorTestHarness<String, Tuple2<String, Long>, Integer> harness,
                             String receiver, long ts) throws Exception {
        harness.processElement(Tuple2.of(receiver, ts), ts);
        List<Integer> out = harness.extractOutputValues();
        return out.get(out.size() - 1);
    }

    @Test
    void countsBeforeRecording_andKeepsTheWindowEdgeAt3h() throws Exception {
        var h = harness();
        assertEquals(0, count(h, "X", 0));
        assertEquals(1, count(h, "X", 60 * MIN));
        assertEquals(2, count(h, "X", 3 * HOUR), "t - 3h is still inside the window");
        assertEquals(2, count(h, "X", 3 * HOUR + 1), "the receiving at 0 just left the window");
    }

    @Test
    void receiversAreCountedSeparately() throws Exception {
        var h = harness();
        count(h, "X", 0);
        count(h, "X", MIN);
        assertEquals(0, count(h, "Y", 2 * MIN));
        assertEquals(2, count(h, "X", 3 * MIN));
    }

    @Test
    void outOfOrderReceivings_areCountedByEventTime() throws Exception {
        var h = harness();
        count(h, "X", 10 * MIN);
        count(h, "X", 30 * MIN);
        // arrives late, from another sender: only the receiving at 10 min happened before it
        assertEquals(1, count(h, "X", 20 * MIN));
        assertEquals(3, count(h, "X", 40 * MIN));
    }

    // same stream, sorted by event time, through the notebook's deque logic (train_model.ipynb)
    @Test
    void matchesTheTrainingDefinition() throws Exception {
        Random random = new Random(7);
        List<Tuple2<String, Long>> txs = new ArrayList<>();
        long ts = 0;
        for (int i = 0; i < 2_000; i++) {
            ts += random.nextInt((int) (10 * MIN));
            txs.add(Tuple2.of("R" + random.nextInt(5), ts));
        }

        Map<String, Deque<Long>> recv = new HashMap<>();
        var h = harness();
        for (Tuple2<String, Long> tx : txs) {
            Deque<Long> q = recv.computeIfAbsent(tx.f0, k -> new ArrayDeque<>());
            while (!q.isEmpty() && q.peekFirst() < tx.f1 - 3 * HOUR) {
                q.pollFirst();
            }
            assertEquals(q.size(), count(h, tx.f0, tx.f1));
            q.addLast(tx.f1);
        }
    }
}
