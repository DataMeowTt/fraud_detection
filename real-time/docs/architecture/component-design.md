# Component Design

This document describes the design of each engine inside `DecisionAggregatorJob`, in the order
they are evaluated. For the overall topology, see `system-overview.md`; for the full request
trace, see `data-flow.md`.

## Common Module (`flink-jobs/common`)

Shared models and (de)serializers used by every other module:

- **Models** (`common/model`): `Transaction`, `FraudRule`, `FraudDecision`, `DecisionStatus`
  (`APPROVED` / `ALERT` / `BLOCK`). All are plain `Serializable` POJOs with Jackson
  `@JsonProperty` annotations mapping to the snake_case wire format defined in
  `schemas/transaction-schema.json`. A `Transaction` is a P2P transfer
  (`source_account_id` → `target_account_id`) with nested `Location` (GPS + IP), `Device` and
  `BehavioralRaw` (PIN retries, session duration) objects.
- **Utilities** (`common/util`): `GeoUtils.haversineKm()`, shared by the CEP impossible-travel
  check and the ML distance feature.
- **Serialization** (`common/serialization`): `TransactionDeserializer` and
  `FraudRuleDeserializer` implement Flink's `DeserializationSchema` to parse the raw JSON bytes
  read from Kafka into the corresponding model class. Anything that fails to parse, validate or map
  is emitted as a classified `DlqRecord` instead (see `data-flow.md` → Dead-Letter Queue).

## Rules Engine (`flink-jobs/rule-engine`)

**Responsibility**: evaluate hard, operator-defined thresholds (e.g. "block any transaction over
1,000,000,000 VND") and account-level blacklists, with rules updatable at runtime.

- `RuleEvaluator` (`rules/processor/RuleEvaluator.java`) is a stateless evaluator: given a
  transaction and the current set of enabled rules, it checks each rule's `field`
  (`amount`, `source_account_id` or `target_account_id`) against its `operator` (`GT`, `GTE`,
  `LT`, `LTE`, `EQ`, `NEQ`) and `threshold`/`value`. The first matching enabled rule determines
  the outcome (`BLOCK` or `ALERT`, per the rule's `action`).
- At startup the transaction generator publishes `AMOUNT_THRESHOLD` (`amount > 1,000,000,000`
  → `BLOCK`) plus one `target_account_id EQ <id>` → `BLOCK` rule per entry in
  `fraud_detection.account_blacklist`, so transfers to known mule accounts are blocked.
- `RuleStateDescriptor` defines the `MapStateDescriptor<String, FraudRule>` broadcast to every
  parallel subtask. New rules arrive on the `rules-updates` Kafka topic and are merged into this
  broadcast state by `DecisionPipeline.processBroadcastElement()` — disabled rules are removed
  from state rather than merely flagged, keeping the active rule set small.
- Rules carry no static configuration; behavior is entirely driven by the broadcast rule set, so
  there is no equivalent to `cep-engine.properties` for this engine.

## CEP Engine (`flink-jobs/cep-engine`)

**Responsibility**: detect suspicious *sequences* of transactions for a given account within a
time window, using Flink's keyed state rather than the Flink CEP library directly.

`CepEvaluator` (`cep/processor/CepEvaluator.java`) runs three patterns, checked in this order
(block patterns first):

| Pattern | Type | Condition |
|---|---|---|
| `IMPOSSIBLE_TRAVEL` | BLOCK | implied speed from the previous transaction's GPS location > 900 km/h (jumps < 10 km ignored as GPS jitter) |
| `RAPID_FANOUT` | BLOCK | transfers ≥ 100,000,000 VND to 2+ distinct target accounts within a 120s window |
| `PIN_BRUTE_FORCE` | ALERT | a transaction with 3+ PIN retries, then 2+ follow-up transactions within a 120s window |

Thresholds are configurable via `cep-engine.properties`, loaded once per operator instance through
`CepEvaluator.loadParams()`. Each pattern owns its per-account keyed state (`ValueState` /
`ListState`) with a TTL, so state does not grow unbounded. All windows are measured on
`simulation_timestamp`, which the generator emits in order within each simulated window.

## ML Scoring Engine (`flink-jobs/ml-scoring`)

**Responsibility**: score transactions that clear both the Rules and CEP checks using a
pre-trained XGBoost model, producing a probability used to decide `ALERT` vs `APPROVED`.

- `FeatureExtractor` (`ml/features/FeatureExtractor.java`) maintains a rolling 24h transaction
  history and the last GPS location per source account, and computes eleven features per
  transaction: `amount`, `hour_of_day`, `avg_amount_24h`, `log_amount_ratio_24h`, `tx_count_1h`,
  `tx_count_3h`, `time_since_last_tx_sec`, `distance_from_last_km`, `pin_retry_count`,
  `session_duration_sec`, `is_rooted_jailbroken`. This feature order must match `FEATURES` in
  `services/ml-training/train.py` exactly.
- `ModelLoader` (`ml/loader/ModelLoader.java`) downloads the serialized model bytes from the
  `ml-models` MinIO bucket.
- `FraudScorer` (`ml/scorer/FraudScorer.java`) loads the XGBoost `Booster` once in `open()` and
  exposes `scoreBatch(float[][])`, which builds a single `DMatrix` for the whole batch rather than
  one `DMatrix` per record — this was a measured latency fix (see `component-design.md`'s sibling
  performance notes / prior latency investigation) to amortize XGBoost4j's JNI call overhead.
- The fraud threshold (default `0.8878`, printed by `train.py`) and MinIO connection details are currently read from
  environment variables with hardcoded fallbacks in `FraudScorer.open()`; the accompanying
  `ml-scoring.properties` resource file is not currently loaded by any code path.

## Decision Engine (`flink-jobs/decision-aggregator`)

**Responsibility**: orchestrate the three engines above into a single decision per transaction,
and persist the result.

- `DecisionAggregatorJob` wires the Kafka sources, broadcast connect, and sinks (see
  `data-flow.md`).
- `DecisionPipeline` (`aggregator/pipeline/DecisionPipeline.java`) is the
  `KeyedBroadcastProcessFunction` (keyed by `source_account_id`) implementing the priority order:
  **Rules → CEP → ML**. Transactions pending an ML score are buffered and scored in batches
  bounded by `MAX_BATCH_SIZE` (1024) or `MAX_WAIT_MS` (30ms), whichever comes first.
- `ClickHouseSink` (`aggregator/sink/ClickHouseSink.java`) batches decisions into ClickHouse
  inserts, flushing on whichever comes first: 5,000 buffered rows or a 2s max-wait timer, via a
  dedicated background flusher thread.
- `FraudAlertSink` (`aggregator/sink/FraudAlertSink.java`) publishes non-`APPROVED` decisions to
  the `fraud-alerts` Kafka topic. **Note**: this sink is implemented but not currently attached to
  the job's output stream in `DecisionAggregatorJob.main()` — wiring it in is a known follow-up
  item.
