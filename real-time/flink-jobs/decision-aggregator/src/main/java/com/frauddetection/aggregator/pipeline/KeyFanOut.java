package com.frauddetection.aggregator.pipeline;

import com.frauddetection.aggregator.pipeline.KeyedTx.KeyType;
import com.frauddetection.common.model.Transaction;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;

/**
 * One copy of every transaction per key type (dynamic partitioning, Flink "Advanced Application Patterns" vol.1).
 * Chained to the source, so the SOURCE copies of an account keep their Kafka order up to {@link KeyedStage}.
 */
public class KeyFanOut implements FlatMapFunction<Transaction, KeyedTx> {

    @Override
    public void flatMap(Transaction tx, Collector<KeyedTx> out) {
        out.collect(new KeyedTx(KeyType.SOURCE, tx.sourceAccountId(), tx));
        out.collect(new KeyedTx(KeyType.TARGET, tx.targetAccountId(), tx));
    }
}
