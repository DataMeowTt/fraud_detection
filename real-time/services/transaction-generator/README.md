# Transaction Generator

Synthetic P2P transfer producer for the fraud detection platform. Each transaction carries rich
per-tx context — GPS location, device fingerprint, session behavior — and is published to the
Kafka `transactions` topic in the wire format of `schemas/transaction-schema.json`. Every
transaction is also written, with its ground-truth label, to ClickHouse so the Flink pipeline's
decisions can be evaluated.

## What It Does

- Seeds a pool of 20,000 accounts, each with a fixed home GPS point (clustered around 5 Vietnamese
  cities), a home IP prefix, and a **fixed device** (`device_id`/`os_version`/`is_rooted_jailbroken`)
  — device is an identity attribute, generated once per account, not re-rolled per transaction.
  100 of them are freshly opened mule accounts; ~60% of the mules are blacklisted (`BL_ACC_xxxxx`).
- Generates P2P transfers between two random accounts in the pool (`source_account_id` →
  `target_account_id`), with `channel` and `payment_method` drawn from a fixed enum, `payment_method`
  constrained to what's valid for the chosen `channel` (`config/settings.py:CHANNEL_PAYMENT_METHODS`).
- `location.lat/lon` and `location.ip_address` are jittered per-tx around the source account's home
  point/prefix (GPS/network noise), not fully random.
- `behavioral_raw` (PIN retry count, session duration) is generated fresh per
  transaction — these are session attributes, not identity attributes, so they aren't account-bound.
- Injects ~0.5% fraud on top of normal traffic, one of five scenarios per injection
  (`generator/fraud_tx.py`):

  | `fraud_pattern` | Shape | Caught by |
  |---|---|---|
  | `HIGH_AMOUNT_SINGLE` | one transfer of 1–2B VND | Rule `AMOUNT_THRESHOLD` |
  | `BLACKLISTED_TARGET` | one transfer to a blacklisted mule | Rule `BLACKLIST_<account>` |
  | `IMPOSSIBLE_TRAVEL` | 2 tx 1–5 min apart, the 2nd ≥ 1,350 km/h away (only the 2nd is fraud) | CEP `IMPOSSIBLE_TRAVEL` |
  | `RAPID_FANOUT` | 5 transfers of 100–300M VND to 5 targets within 2 min (all 5 are fraud; CEP can only flag from the 2nd) | CEP `RAPID_FANOUT` |
  | `PIN_BRUTE_FORCE` | a 3–4 PIN-retry probe, then 3 large fast transfers within 1 min (all 4 are fraud; CEP flags from the 1st transfer) | CEP `PIN_BRUTE_FORCE` |

  Labels say who made the transaction (the fraudster or the account owner), not what a detector
  can catch, so the dashboards measure the detection gap. Normal traffic and fraud scenarios never
  send to blacklisted accounts, except `BLACKLISTED_TARGET`.

- Each simulated window is sent in event-time order, so per-account sequences reach Flink in the
  order they happened.
- Serializes straight from a nested `dict` via `orjson.dumps()`, validating every payload against
  the schema first (`fastjsonschema`, compiled once).

## Directory Layout

```
src/
  main.py                     entry point: publishes startup rules, runs the TPS-paced send loop
  producer.py                  Kafka producer: stamps produced_at, validates, orjson.dumps() to bytes
  config/settings.py           TPS, account pool, city coordinates, channel/payment-method map,
                                 behavioral distributions, default rules
  generator/
    account_pool.py             one-off script: builds and seeds the 20k account pool + blacklist
    tx_builder.py                per-transaction field generation (amount, channel, location,
                                   device, behavioral_raw)
    fraud_tx.py                  one injector function per fraud scenario
    engine.py                    per-second window generation, fraud injection, event-time sort
  utils/
    clickhouse.py                ClickHouse client, account/blacklist read, ground-truth writes
    schema_validator.py          payload validation against schemas/transaction-schema.json
    truncate_ground_truth.py     truncates fraud_detection.ground_true_transactions
  reports/
    latency_report.py            end-to-end latency (avg, percentiles, slowest decisions)
    fraud_eval_report.py         detection / false-positive rate, detection by fraud_pattern
```

## Setup

```bash
pip install -r requirements.txt
```

Requires `KAFKA_BOOTSTRAP_SERVERS` (default `localhost:29092`), `CLICKHOUSE_HOST` (default
`localhost`) pointing at a running stack, and `TRANSACTION_SCHEMA_PATH` (default
`/app/schemas/transaction-schema.json`, the path mounted in Docker). For local runs:

```bash
export TRANSACTION_SCHEMA_PATH=../../schemas/transaction-schema.json
```

## Usage

All commands run from this directory (`services/transaction-generator`), with Kafka and
ClickHouse up (`cd ../../infra && docker compose up -d`).

### 1. Seed the account pool

One-time, or whenever the account profile settings change. Truncates and re-seeds
`fraud_detection.accounts` and `fraud_detection.account_blacklist`:

```bash
python -m src.generator.account_pool
```

### 2. Run the generator

```bash
python -m src.main              # TPS from config/settings.py (TPS = 5000)
python -m src.main --tps 500    # override the starting TPS
```

**Every run starts from an empty pipeline** (`src/utils/fresh_run.py`). The simulated clock restarts at
`START_DATE` each run, so the previous run's data and Flink state would overlap the new one on the
event-time axis (and its watermark would make new events late). Before sending anything the generator:

1. cancels the running `DecisionAggregatorJob`,
2. deletes and recreates `transactions`, `rules-updates`, `transactions-dlq`, `rules-updates-dlq`,
3. truncates `transactions`, `ground_true_transactions` and `dlq_records` in ClickHouse
   (`accounts` and `account_blacklist` are kept),
4. resubmits the job from the newest `decision-aggregator` jar uploaded to Flink (`make up` uploads it),
   with empty state, and waits until it is RUNNING.

This needs `FLINK_URL` (default `http://localhost:8081`; `http://jobmanager:8081` in Docker).

It then publishes the rules to `rules-updates` — `AMOUNT_THRESHOLD` (amount > 1B VND →
BLOCK) plus one `target_account_id EQ <id>` → BLOCK rule per `account_blacklist` entry — then
waits 2s so they reach Flink's broadcast state before the first transaction.

Every real second the generator then sends one simulated window (1–4 simulated hours, a full
simulated day every 21 seconds):

- `TPS` normal transactions plus ~`FRAUD_RATIO` (0.5%) fraud transactions on top — e.g. `--tps 1000`
  sends ~1,005 tx/s. Fraud scenarios emit 1–5 tx each, so a window may get more or none; the shortfall
  or overshoot carries over to the next windows, so the ratio holds on average at any TPS.
- To Kafka `transactions`: the payload **without** `is_fraud`/`fraud_pattern`, plus `produced_at`
  (wall-clock UTC, stamped in `send()` right before `producer.produce()` — not when the window is
  generated, since windows wait up to `QUEUE_BUFFER_SECONDS` in the queue).
- To ClickHouse `fraud_detection.ground_true_transactions`: every tx **with** its ground-truth
  label and the same `produced_at` that was sent to Kafka.

```
[rules] published 51 rules
[tps] running at 500 — type a new value + Enter (or write it to /tmp/tps_control) to change it live
[sent] this_window=  511  fraud= 10  total=511  total_fraud=10  queue=5
[sent] this_window=  513  fraud= 11  total=1,024  total_fraud=21  queue=5
```

### 3. Change TPS while running

Type the new TPS in the same terminal and press Enter, or write it to `/tmp/tps_control` — no
restart needed:

```
2000⏎
[tps] 500 -> 2000 (applies after the ~5 already-buffered windows)
```

- The new value takes effect after ~`QUEUE_BUFFER_SECONDS` (5) seconds — the windows already
  buffered in the queue were generated at the old TPS and are sent first.
- Non-integer or non-positive input is rejected and the current TPS is kept.
- In Docker (`docker compose --profile seed up transaction-generator`), either `docker attach` to
  the container and type, or `docker exec <container> sh -c "echo 2000 > /tmp/tps_control"` —
  the latter is what `benchmarks/load_test.py` uses.

### 4. Evaluate results

Once the Flink pipeline has processed the stream:

```bash
python -m src.reports.latency_report
python -m src.reports.fraud_eval_report
```

### 5. Stop

Press `Ctrl+C`: buffered ground-truth rows are flushed to ClickHouse, then pending Kafka messages.
If Kafka is unreachable, shutdown blocks in `producer.flush()` — kill the process.
