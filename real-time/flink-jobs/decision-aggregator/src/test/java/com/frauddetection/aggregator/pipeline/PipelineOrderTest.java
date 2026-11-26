package com.frauddetection.aggregator.pipeline;

import com.frauddetection.common.model.DecisionStatus;
import com.frauddetection.common.model.FraudDecision;
import com.frauddetection.common.model.FraudRule;
import com.frauddetection.common.model.Transaction;
import com.frauddetection.rules.state.RuleStateDescriptor;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The job topology on a MiniCluster (parallelism 4): many accounts each run BRUTE_FORCE (3 failed logins, then
 * a big cash-out), every tx to a different receiver, so the TARGET copies spread over all subtasks.
 * The SOURCE copies must still reach CEP in order: every cash-out gets BLOCK BRUTE_FORCE.
 */
class PipelineOrderTest {

    @Test
    void cepSeesEachAccountInOrder_whileTargetCopiesFanOut() throws Exception {
        int accounts = 200;
        List<Transaction> txs = new ArrayList<>();
        Set<String> cashOuts = new java.util.HashSet<>();
        for (int i = 0; i < accounts; i++) {
            String acc = "ACC_" + i;
            Transaction fails = TestTxs.tx(acc + "-fail", acc, "RCV_" + i + "_a", 100_000, i);
            fails.behavior.failedLoginCount = 4;
            Transaction cashOut = TestTxs.tx(acc + "-cash", acc, "RCV_" + i + "_b", 50_000_000, i + 60);
            txs.add(fails);
            txs.add(cashOut);
            cashOuts.add(cashOut.txId);
        }

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(4);
        FraudRule noRule = new FraudRule();
        noRule.ruleId = "NONE";
        noRule.enabled = false;

        // one source subtask = one Kafka partition holding these accounts
        DataStream<Transaction> source = env.fromData(txs).setParallelism(1);
        DataStream<FraudDecision> decisions = source
                // same parallelism as the source so it chains to it, as in the job (source = flatMap = 10);
                // otherwise the source -> flatMap rebalance reorders an account's txs before keyBy
                .flatMap(new KeyFanOut()).setParallelism(1)
                .keyBy(keyed -> keyed.key)
                .connect(env.fromData(noRule).broadcast(RuleStateDescriptor.DESCRIPTOR))
                .process(new KeyedStage())
                .keyBy(part -> part.txId)
                .process(new TestTxs.StubMerger());

        Map<String, FraudDecision> byTx = new HashMap<>();
        decisions.executeAndCollect().forEachRemaining(d -> byTx.put(d.txId, d));

        Set<String> blocked = byTx.values().stream()
                .filter(d -> d.status == DecisionStatus.BLOCK && "BRUTE_FORCE".equals(d.cepPattern))
                .map(d -> d.txId)
                .collect(Collectors.toSet());
        assertEquals(cashOuts, blocked);
    }
}
