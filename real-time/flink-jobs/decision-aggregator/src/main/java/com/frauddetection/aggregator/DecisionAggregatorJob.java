package com.frauddetection.aggregator;

import com.frauddetection.aggregator.pipeline.DecisionMerger;
import com.frauddetection.aggregator.pipeline.KeyFanOut;
import com.frauddetection.aggregator.pipeline.KeyedStage;
import com.frauddetection.aggregator.pipeline.PartialResult;
import com.frauddetection.aggregator.sink.FraudAlertSink;
import com.frauddetection.aggregator.sink.IcebergRows;
import com.frauddetection.aggregator.sink.IcebergSink;
import com.frauddetection.aggregator.sink.RawTransaction;
import com.frauddetection.common.model.DecisionStatus;
import com.frauddetection.common.model.DlqRecord;
import com.frauddetection.common.model.FraudDecision;
import com.frauddetection.common.model.FraudRule;
import com.frauddetection.common.model.Transaction;
import com.frauddetection.common.serialization.DlqRecordSerializationSchema;
import com.frauddetection.common.serialization.FraudRuleDeserializer;
import com.frauddetection.common.serialization.TransactionDeserializer;
import com.frauddetection.common.util.EitherSplitFunction;
import com.frauddetection.rules.state.RuleStateDescriptor;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.types.Either;
import org.apache.flink.util.OutputTag;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

public class DecisionAggregatorJob {

    private static final String KAFKA_BROKERS  = System.getenv().getOrDefault(
            "KAFKA_BOOTSTRAP_SERVERS", "localhost:29092");
    private static final String CONSUMER_GROUP = "decision-aggregator";
    // EXACTLY_ONCE (default): no duplicate rows in Iceberg after a restart; AT_LEAST_ONCE skips barrier alignment
    private static final CheckpointingMode CHECKPOINT_MODE = CheckpointingMode.valueOf(
            System.getenv().getOrDefault("CHECKPOINT_MODE", "EXACTLY_ONCE"));
    private static final int WRITE_PARALLELISM = 2;

    public static void main(String[] args) throws Exception {

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(6);  // = transactions partitions
        env.enableCheckpointing(60_000);
        env.getCheckpointConfig().setCheckpointingConsistencyMode(CHECKPOINT_MODE);

        KafkaSource<Either<Transaction, DlqRecord>> txSource = KafkaSource.<Either<Transaction, DlqRecord>>builder()
                .setBootstrapServers(KAFKA_BROKERS)
                .setTopics("transactions")
                .setGroupId(CONSUMER_GROUP)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setDeserializer(new TransactionDeserializer())
                .build();

        KafkaSource<Either<FraudRule, DlqRecord>> rulesSource = KafkaSource.<Either<FraudRule, DlqRecord>>builder()
                .setBootstrapServers(KAFKA_BROKERS)
                .setTopics("rules-updates")
                .setGroupId(CONSUMER_GROUP + "-rules")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setDeserializer(new FraudRuleDeserializer())
                .build();

        OutputTag<DlqRecord> txDlqTag   = new OutputTag<DlqRecord>("transactions-dlq") {};
        OutputTag<DlqRecord> ruleDlqTag = new OutputTag<DlqRecord>("rules-updates-dlq") {};

        SingleOutputStreamOperator<Transaction> transactionsRaw = env
                .fromSource(txSource, WatermarkStrategy.noWatermarks(), "kafka-transactions")
                .process(new EitherSplitFunction<>(txDlqTag))
                .name("split-transactions-dlq");

        DataStream<Transaction> transactions = transactionsRaw.assignTimestampsAndWatermarks(
                WatermarkStrategy.<Transaction>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                        .withTimestampAssigner((tx, ts) -> parseEpochMs(tx.eventTimestamp)));

        SingleOutputStreamOperator<FraudRule> rulesRaw = env
                .fromSource(rulesSource, WatermarkStrategy.noWatermarks(), "kafka-rules")
                .setParallelism(1)
                .process(new EitherSplitFunction<>(ruleDlqTag))
                .setParallelism(1)
                .name("split-rules-dlq");

        BroadcastStream<FraudRule> broadcastRules = rulesRaw.broadcast(RuleStateDescriptor.DESCRIPTOR);

        // each tx is copied per key type ("S|sender", "T|receiver") and keyed by that string; the SOURCE copy
        // still has one path per account (source -> keyed stage), so CEP sees an account's txs in Kafka order
        SingleOutputStreamOperator<PartialResult> partials = transactions
                .flatMap(new KeyFanOut()).name("key-fan-out")
                .keyBy(keyed -> keyed.key)
                .connect(broadcastRules)
                .process(new KeyedStage()).name("keyed-stage");

        // the two parts of a tx meet again by tx_id; ordering across txs doesn't matter any more here
        SingleOutputStreamOperator<FraudDecision> decisions = partials
                .keyBy(part -> part.txId)
                .process(new DecisionMerger()).name("decision-merger");

        // warmup traffic exercises the whole pipeline but stays out of the tables (dashboard, Grafana, eval)
        DataStream<FraudDecision> recorded = decisions.filter(d -> !d.warmup).name("drop-warmup");
        IcebergSink decisionTable = IcebergSink.glue("decision_transactions", WRITE_PARALLELISM);
        decisionTable.append(decisionTable.rows(recorded, IcebergRows::decision, "decision-rows"),
                "decision-iceberg-sink");
        // the feature vector + score of every ML-scored tx (Rules / CEP decided ones never get features)
        IcebergSink enrichedTable = IcebergSink.glue("enriched_transactions", WRITE_PARALLELISM);
        enrichedTable.append(enrichedTable.rows(recorded.filter(d -> d.features != null).name("ml-scored"),
                IcebergRows::enriched, "enriched-rows"), "enriched-iceberg-sink");
        // ALERT / BLOCK, seconds before they are committed to Iceberg
        recorded.filter(d -> d.status != DecisionStatus.APPROVED).name("alerts")
                .sinkTo(FraudAlertSink.create(KAFKA_BROKERS)).name("fraud-alerts-sink");

        // DLQ records go to Kafka (source of truth for services/dlq-tool replay) and to Iceberg (DLQ dashboard)
        DataStream<DlqRecord> txDlq = transactionsRaw.getSideOutput(txDlqTag)
                .union(partials.getSideOutput(KeyedStage.PROCESSING_DLQ));
        txDlq.sinkTo(dlqSink("transactions-dlq")).name("transactions-dlq-sink");

        DataStream<DlqRecord> ruleDlq = rulesRaw.getSideOutput(ruleDlqTag);
        ruleDlq.sinkTo(dlqSink("rules-updates-dlq"))
                .setParallelism(1)
                .name("rules-updates-dlq-sink");

        IcebergSink dlqTable = IcebergSink.glue("dlq_records", 1);
        DataStream<RowData> dlqRows = dlqTable.rows(txDlq, r -> IcebergRows.dlq("transactions-dlq", r), "tx-dlq-rows")
                .union(dlqTable.rows(ruleDlq, r -> IcebergRows.dlq("rules-updates-dlq", r), "rules-dlq-rows"));
        dlqTable.append(dlqRows, "dlq-iceberg-sink");

        // ground truth: the labelled copy of every tx, straight into Iceberg; NOT connected to the detection above
        KafkaSource<RawTransaction> rawSource = KafkaSource.<RawTransaction>builder()
                .setBootstrapServers(KAFKA_BROKERS)
                .setTopics("raw-transactions")
                .setGroupId(CONSUMER_GROUP + "-raw")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new RawTransaction.Deserializer())
                .build();
        IcebergSink rawTable = IcebergSink.glue("raw_transactions", WRITE_PARALLELISM);
        rawTable.append(rawTable.rows(
                env.fromSource(rawSource, WatermarkStrategy.noWatermarks(), "kafka-raw-transactions"),
                IcebergRows::raw, "raw-rows"), "raw-iceberg-sink");

        env.execute("DecisionAggregatorJob");
    }

    private static KafkaSink<DlqRecord> dlqSink(String topic) {
        return KafkaSink.<DlqRecord>builder()
                .setBootstrapServers(KAFKA_BROKERS)
                // flushed on checkpoint, so a DLQ record isn't lost once its source offset is committed
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setRecordSerializer(KafkaRecordSerializationSchema.<DlqRecord>builder()
                        .setTopic(topic)
                        .setKeySerializationSchema(
                                record -> record.txId == null ? null : record.txId.getBytes(StandardCharsets.UTF_8))
                        .setValueSerializationSchema(new DlqRecordSerializationSchema())
                        .build())
                .build();
    }

    private static long parseEpochMs(String isoTimestamp) {
        return java.time.Instant.parse(isoTimestamp).toEpochMilli();
    }
}
