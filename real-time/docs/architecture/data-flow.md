# Data Flow

This document traces a single transaction — and a single rule update — end to end through the
platform. For component-level design, see `component-design.md`.

## Transaction Lifecycle

1. **Production**: `services/transaction-generator` builds a `Transaction` record (see
   `schemas/transaction-schema.json`), stamps `produced_at` with the current wall-clock time right
   before producing, validates it against the schema, and publishes it to the Kafka
   `transactions` topic (10 partitions), keyed by `source_account_id`. The same transaction, with
   its `produced_at` and ground-truth label, is written to `fraud_detection.ground_true_transactions`.

2. **Ingestion**: `DecisionAggregatorJob` consumes `transactions` via a `KafkaSource` with a
   bounded-out-of-orderness watermark strategy (5s), using `simulation_timestamp` as the
   event-time field, and keys the stream by `source_account_id`.

3. **Rule check**: `DecisionPipeline.processElement()` first calls `RuleEvaluator.evaluate()`
   against the current broadcast rule set. If a rule matches, the transaction is immediately
   decided (`BLOCK` or `ALERT`) and flows straight to the sinks — CEP and ML are skipped.

4. **CEP check**: if no rule matched, `CepEvaluator.evaluate()` runs the three sequence-based
   patterns (see `component-design.md`) against per-account keyed state. A match again short-
   circuits straight to the sinks.

5. **ML scoring**: if both prior stages pass, `FeatureExtractor.extract()` computes the eleven-value
   feature vector from rolling per-account state, and the transaction is placed in a pending
   batch. The batch is scored by `FraudScorer.scoreBatch()` once it reaches `MAX_BATCH_SIZE`
   (1024) or `MAX_WAIT_MS` (30ms) elapses, whichever comes first (a processing-time timer drives
   the timeout path). The resulting score is compared against the fraud threshold to produce
   `ALERT` or `APPROVED`.

6. **Decision persistence**: every decision, regardless of which stage produced it, is written to
   a `FraudDecision` record with `producedAt` (copied from the source transaction) and
   `decidedAt` (stamped at decision time) and passed to `ClickHouseSink`. The sink batches records
   in a bounded queue and flushes to `fraud_detection.transactions` on whichever comes first:
   5,000 buffered rows or a 2s max-wait timer.

7. **Alerting**: `FraudAlertSink` is designed to publish every non-`APPROVED` decision to the
   `fraud-alerts` Kafka topic for downstream consumers. It is currently implemented but not
   attached to the job's output stream (see `component-design.md`).

## Latency Measurement

Every `FraudDecision` carries both `producedAt` (when the source transaction entered Kafka) and
`decidedAt` (when `DecisionPipeline` reached a verdict). End-to-end latency is computed in
ClickHouse as `dateDiff('millisecond', produced_at, decided_at)`, aggregated as needed (avg,
p50/p95/p99). This is the same query pattern used by
`services/transaction-generator/src/reports/latency_report.py` and `benchmarks/metrics_collector.py`.

## Dead-Letter Queue

A bad message never crashes the job and is never silently dropped. It becomes a `DlqRecord`
(`common/model/DlqRecord.java`): raw payload, source topic/partition/offset, `stage`, `errorType`,
`errorMessage`, `txId` and `attempt`.

```
transactions ──► TransactionDeserializer ──► DecisionPipeline (Rules → CEP) ──► decisions
                   │ INVALID_JSON                │ PROCESSING_ERROR
                   │ SCHEMA_VIOLATION            │ (RuntimeException while evaluating one tx)
                   │ MAPPING_ERROR               │
                   └──────────────┬──────────────┘
                                  ├──► Kafka transactions-dlq   (AT_LEAST_ONCE, key = txId)
                                  └──► ClickHouse dlq_records   (Grafana "Fraud Detection — DLQ")
```

1. **Deserialize stage**: `TransactionDeserializer` parses the JSON, validates it against
   `schemas/transaction-schema.json`, maps it to `Transaction`, and checks both timestamps parse —
   anything that fails here would otherwise fail the job downstream. Rule updates go through the same
   classification in `FraudRuleDeserializer` into `rules-updates-dlq`.
2. **Process stage**: `DecisionPipeline` catches a `RuntimeException` thrown while evaluating one
   transaction and routes it to the `PROCESSING_DLQ` side output. `out.collect()` stays outside that
   `try`, so failures of the chained ClickHouse sink are not mistaken for bad data: those fail the job,
   which restarts from the last checkpoint (`restart-strategy.type: fixed-delay`, 5 attempts, 10s apart).
3. **Replay**: the `dlq-tool` service consumes the DLQ continuously, applies every named fix, re-validates
   and produces fixed transactions back to `transactions` with an `x-dlq-attempt` header that the
   deserializer carries into the next `DlqRecord`. A record that is still invalid after the fixes, or has
   already failed 3 replays, is dropped: its offset is committed and DLQ retention deletes it.

## Rule Update Propagation

Rule updates follow a separate, simpler path that intersects the transaction flow only through
broadcast state:

1. A `FraudRule` JSON payload is published to the `rules-updates` Kafka topic (1 partition). The
   transaction generator does this once at startup (the amount threshold plus one blacklist rule
   per `account_blacklist` entry), before it sends any transaction.
2. `DecisionAggregatorJob` consumes it via a second `KafkaSource`, broadcast to all parallel
   subtasks using `RuleStateDescriptor.DESCRIPTOR`.
3. `DecisionPipeline.processBroadcastElement()` updates the shared `BroadcastState`: enabled
   rules are stored under their `rule_id`; disabled rules are removed.
4. Every subsequent transaction evaluated by any subtask — regardless of which task manager
   received the rule update — sees the new rule immediately, with no job restart.

This propagation delay (rule produced → rule enforced) is what
`flink-jobs/rule-engine/src/test/java/com/frauddetection/rules/RuleEngineTest.java` measures: it
records the timestamp at which a `BLOCK` rule is acknowledged by Kafka, sends a burst of
transactions for the targeted account, and measures the time until the first `BLOCK` decision for
that account appears in ClickHouse.

## Offline ML Training Flow (separate from the online path)

The model scored by `FraudScorer` at runtime is trained offline and is not part of the streaming
data flow:

1. `services/ml-training/train.py` generates a labelled dataset with the transaction generator's
   own code (same account pool and fraud scenarios), computes the same eleven features as
   `FeatureExtractor`, trains an XGBoost classifier, and saves it as `data/model_detection.json`
   along with the F1-optimal threshold.
2. `minio-init` (docker compose) uploads `data/model_detection.json` to the `ml-models` bucket under
   the key `FraudScorer` expects (`MINIO_MODEL_KEY`, default `model_detection.json`);
   `export_ml.py` does the same by hand against a running stack.
3. `FraudScorer.open()` downloads and loads this model once when the Flink job starts.
