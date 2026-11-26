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

**Responsibility**: evaluate hard, operator-defined rules on single transactions, updatable at runtime.

- `RuleEvaluator` (`rules/processor/RuleEvaluator.java`) is stateless. A rule's `field` is a dot path into
  the payload (`amount`, `is_jailbroken`, `behavior.session_duration`, `source_account.source_account_id`, …,
  see `schemas/rule-schema.json`); numeric fields compare against `threshold` (`GT`/`GTE`/`LT`/`LTE`/`EQ`/`NEQ`),
  text and boolean fields against `value` (`EQ`/`NEQ`). If several rules match, a `BLOCK` rule wins over an
  `ALERT` rule.
- At startup the transaction generator publishes:

  | rule_id | condition | action |
  |---|---|---|
  | `HIGH_AMOUNT_SINGLE` | `amount > 1,000,000,000` | BLOCK |
  | `JAILBROKEN_DEVICE` | `is_jailbroken = true` | BLOCK |
  | `SHORT_SESSION` | `behavior.session_duration < 7` | ALERT |
  | `NEW_DEVICE` | `is_new_device = true` | ALERT |

- `RuleStateDescriptor` defines the `MapStateDescriptor<String, FraudRule>` broadcast to every parallel
  subtask. Rules arrive on `rules-updates` and are merged by `KeyedStage.processBroadcastElement()`;
  disabled rules are removed from state.

## CEP Engine (`flink-jobs/cep-engine`)

**Responsibility**: detect suspicious transactions and *sequences* per source account, using Flink keyed
state. Every pattern is severe, so a match is always `BLOCK`.

`CepEvaluator` (`cep/processor/CepEvaluator.java`) runs every pattern on every transaction (so each pattern's
state stays current) and reports the first match, in this order:

| Pattern | Condition |
|---|---|
| `BLACKLISTED_TARGET` | `target_account.target_account_id` starts with `BL_ACC_` (no lookup table) |
| `IMPOSSIBLE_TRAVEL` | implied speed from the previous transaction's GPS > 900 km/h (jumps < 10 km ignored) |
| `RAPID_FANOUT` | 2+ transfers of 50M–300M VND within 120s |
| `BRUTE_FORCE` | a tx with `failed_login_count` or `failed_pin_count` ≥ 3 arms it; a later tx within 300s that is ≥ 20M VND matches |

Thresholds live in `cep-engine.properties`. Per-account state (`ValueState` / `ListState`) has a TTL. All
windows are measured on `event_timestamp`.

## ML Scoring Engine (`flink-jobs/ml-scoring`)

Scores every transaction that passed Rules and CEP with the XGBoost model trained in
`../ml-training/notebooks/train_model.ipynb` (`ml-models/model_detection.json` in MinIO, uploaded by `minio-init`).

- `FeatureExtractor` (`ml/features/FeatureExtractor.java`) builds the 24 model features, in the order of
  `FEATURE_NAMES` (= `FEATURES` in `train_model.ipynb`):
  - from the transaction: `hour_of_day` (Vietnam time), `is_credit`, `is_gambling`, `is_jewelry`, `is_p2p`,
    `session_duration`, `failed_pin_count`, `failed_login_count` (no `is_new_device`: the `NEW_DEVICE` rule stops
    those transactions before ML, so the model is trained without them);
  - from Flink state per source account (last 3h of transactions + the previous one): `tx_count_1h`, `tx_count_3h`,
    `same_target_count_1h`, `time_since_last_tx_sec`, `distance_from_last_km`, `ip_changed`, and the credit spend
    behind `credit_spend_ratio_3h`. Every transaction feeds this state, including those Rules / CEP decided;
  - from `RedisFeatureStore`: the account pool profile (`persona_code`, `is_new_target` from `familiar_account`,
    `log_amount_ratio_24h / 7d / 30d` from `avg_amount_*`) and the relationship features built on them.
    Redis (container `redis`, UI `redisinsight` on :5540) holds one hash per account, `account:<id>` with `persona`,
    `familiar_account` (comma-separated), `avg_amount_24h / 7d / 30d`, loaded from `fraud_detection.accounts` by
    `redis-init` (`infra/redis/scripts/load-accounts.sh`; `make redis-load` after re-seeding the pool). One `HGETALL`
    per scored transaction (Jedis, 500ms timeout). An unknown account or an unreachable Redis gives NaN features
    (logged once a minute) instead of failing the job. The end-of-day recompute of `avg_amount_*` is not built yet:
    the values stay those of the pool;
  - from Flink state per receiver, `ReceivingWindow` (`ml/features/ReceivingWindow.java`): `target_receiving_3h`,
    the receiver's P2P transfers (from every account) in `[t − 3h, t]`, as in training: an active mule gets ~15,
    an ordinary account ~1. It runs on the TARGET copy of
    the transaction (see Decision Engine) and is filled into the vector by `DecisionMerger`, for P2P transfers only
    (merchants always receive a lot: there the count only reflects traffic, so P2M / ME2ME keep NaN, as in training).
- `ModelLoader` (`ml/loader/ModelLoader.java`) downloads the model bytes from MinIO.
- `FraudScorer` (`ml/scorer/FraudScorer.java`) loads the `Booster` once in `open()`, fails fast if the model's
  feature names differ from `FEATURE_NAMES`, and scores a whole batch with one `DMatrix` (amortizes the JNI call).
  It decides: score ≥ block threshold → `BLOCK`; within `ML_ALERT_MARGIN` (default 0.1) under it → `ALERT`;
  otherwise `APPROVED`. The block threshold is the `threshold` attribute stored in the model file
  (`ML_BLOCK_THRESHOLD` overrides it). xgboost4j must match the Python xgboost version that trained the model.

## Decision Engine (`flink-jobs/decision-aggregator`)

**Responsibility**: orchestrate the three engines above into a single decision per transaction,
and persist the result.

- `DecisionAggregatorJob` wires the Kafka sources, broadcast connect, and sinks (see
  `data-flow.md`).
- Keying by key type (dynamic partitioning, as in Flink's "Advanced Application Patterns" vol.1):
  `KeyFanOut` copies every transaction once per key type into a `KeyedTx` envelope, and the stream is keyed by
  the envelope's string key:

  | Key type | Key | Used for |
  |---|---|---|
  | `SOURCE` | `S|<source_account_id>` | Rules, CEP, sender ML features |
  | `TARGET` | `T|<target_account_id>` | `target_receiving_3h` |

  The prefix keeps an account's state as sender apart from its state as receiver. `KeyFanOut` is chained to the
  source, so the SOURCE copies of an account still travel one network channel and reach CEP in Kafka order.
  (Keying by receiver first and by sender afterwards would not: an account's transactions would reach the second
  `keyBy` from different subtasks and could swap, breaking BRUTE_FORCE / IMPOSSIBLE_TRAVEL.)
- `KeyedStage` (`aggregator/pipeline/KeyedStage.java`), a `KeyedBroadcastProcessFunction`, handles each copy by
  its key type: SOURCE runs **Rules → CEP**, and if both pass extracts the sender features; TARGET runs
  `ReceivingWindow`. Each emits a `PartialResult`.
- `DecisionMerger` (`aggregator/pipeline/DecisionMerger.java`) is keyed by `tx_id` and joins the two parts: a
  Rules / CEP decision is emitted as is; otherwise `target_receiving_3h` goes into the vector (P2P only) and the transaction
  is ML scored in batches bounded by `MAX_BATCH_SIZE` (1024) or `MAX_WAIT_MS` (30ms), whichever comes first.
  A part still missing after 2s: a lone SOURCE part is decided with `target_receiving_3h` = NaN, a lone TARGET
  part (its SOURCE copy was dead-lettered) is dropped.
- `ClickHouseSink` (`aggregator/sink/ClickHouseSink.java`) batches decisions into ClickHouse
  inserts, flushing on whichever comes first: 500 buffered rows or a 500ms max-wait timer, via a
  dedicated background flusher thread. Two instances (warmup traffic excluded):
  - `decision_transactions`: every decision;
  - `enriched_transactions` (`ClickHouseSink.enriched()`): ML-scored transactions only, `tx_id` + the 24 features
    (one `Nullable(Float32)` column each, named as `FEATURE_NAMES`; NULL = NaN for the model) + `ml_score`. Rules / CEP
    decided transactions never get features, so they are not there. The rest of the transaction is a join on `tx_id`
    with `decision_transactions` / `raw_transactions`.
- `FraudAlertSink` (`aggregator/sink/FraudAlertSink.java`) publishes non-`APPROVED` decisions to
  the `fraud-alerts` Kafka topic. **Note**: this sink is implemented but not currently attached to
  the job's output stream in `DecisionAggregatorJob.main()` — wiring it in is a known follow-up
  item.
