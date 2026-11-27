# Transaction Generator

Synthetic banking transaction producer for the fraud detection platform. It runs on the laptop and publishes
transactions to the Kafka `transactions` topic of the AWS stack-node, plus every transaction with its ground-truth
label to `raw-transactions`, which Flink sinks into the Iceberg table `fraud.raw_transactions` so the pipeline's
decisions can be evaluated (through Athena).

## Layout

```
src/
  main.py                 entry point: fresh run, publish rules, 1 tick per second send loop
  settings.py             every knob: throughput curve, clock, personas, traffic mix, fraud parameters, rules
  generator/
    pool.py               builds + seeds the account pool (python -m src.generator.pool), Pool lookup
    clock.py              simulated clock: daily activity curve -> event timestamps per tick
    transaction.py        transaction dict + shared field helpers (target, location, behavior)
    normal.py             normal traffic
    fraud.py              one function per fraud scenario
    engine.py             one tick = N normal (hourly curve) + fraud, sorted by event time
  infra/
    kafka.py              producer, payload without labels, produced_at stamping, labelled copy (raw-transactions)
    lake.py               account pool: s3://<bucket>/seed/accounts.parquet + Iceberg fraud.accounts
    athena.py             Athena client + the run's time window for the reports
    fresh_run.py          resets the Flink job and Kafka topics before a run
  reports/
    latency.py            end-to-end latency (avg, percentiles, slowest decisions)
    fraud_eval.py         detection / false-positive rate, detection per fraud_pattern
```

## Transaction (Kafka payload)

```json
{
  "tx_id": "tx_<32 hex>",
  "event_timestamp": "2026-01-01T01:23:45.678Z",
  "produced_at": "2026-11-18T08:00:00.123456Z",
  "amount": 250000,
  "txn_type": "TRANSFER | PAYMENT | WITHDRAWAL | TOPUP | BILL_PAY",
  "channel": "MOBILE | IB | ATM | POS | QR",
  "source_account": {
    "source_account_id": "ACC_00042",
    "card_type": "Debit | Credit"
  },
  "counterparty_type": "P2P | P2M | ME2ME",
  "target_account": {
    "target_account_id": "ACC_01234",
    "merchant_id": "MER_01234 | null",
    "mcc": "5411 | null"
  },
  "is_new_device": false,
  "is_jailbroken": false,
  "gps_lat": 21.03,
  "gps_lon": 105.85,
  "ip_prefix": "14.232.208",
  "behavior": {
    "session_duration": 42.5,
    "failed_login_count": 0,
    "failed_pin_count": 0
  }
}
```

- `event_timestamp` is the simulated time (UTC); `produced_at` is wall-clock time right before `produce()`,
  used for end-to-end latency.
- `merchant_id` / `mcc` are only set for `P2M`. Target account attributes (e.g. its age) are not in the payload:
  the ML layer enriches them from the account pool (Redis). `ME2ME` means the owner
  is on both sides (own e-wallet top-up, ATM withdrawal), so the target is the source account.
- Message key: `source_account_id`. `is_fraud` / `fraud_pattern` are only on `raw-transactions` (same payload, same
  `produced_at`, plus the two labels); the detection pipeline never reads that topic.

## Account pool

20,000 accounts in `s3://<bucket>/seed/accounts.parquet` (read by the generator and the Redis loader) and the
Iceberg table `fraud.accounts`:

| Field | Meaning |
|---|---|
| `avg_amount_24h` / `avg_amount_7d` / `avg_amount_30d` | historical average amounts; `avg_amount_30d` is drawn from the persona's range |
| `home_lat`, `home_lon`, `home_ip_prefix` | home location around one of 5 Vietnamese cities |
| `account_age` | days, at the simulation start date |
| `persona` | `STUDENT`, `EMPLOYEE`, `MERCHANT`, `RETIREE` |
| `kyc_level`, `kyc_status` | `BASIC`/`BIOMETRIC_VERIFIED`, `VERIFIED`/`PENDING`/`EXPIRED` |
| `familiar_account` | 2–8 accounts this account transfers to regularly |

`MERCHANT` accounts are the P2M targets. Their `merchant_id` and `mcc` are derived from the account id
(same result every run) instead of being stored. MCCs: 5411 grocery, 5812 restaurant, 5999 retail,
5541 fuel, 4814 telecom (TOPUP), 4900 utilities (BILL_PAY), 7995 gambling/betting.

## Normal traffic

- **Simulated date**: Iceberg keeps every run and there is no run_id, so runs must not share simulated time.
  The simulated clock is a continuous function of real time (`SIM_EPOCH` at `REAL_EPOCH`, then 1,440× faster) and a
  run starts at the next local midnight of that clock (`START_DATE` in `settings.py`): a later run always starts
  after an earlier one ended. The price: dates move ~4 simulated years per real day.
- **Time of day**: 1 tick = 1 real second = 1 / `TICKS_PER_DAY` of a simulated day: 24 simulated minutes at demo
  speed (60 ticks a day), 4 simulated seconds in the 6h benchmark (21,600 ticks a day, `GEN_TICKS_PER_DAY`).
  Normal tx per tick ~ Poisson(`MIN_THROUGHPUT` (300) + (`MAX_THROUGHPUT` (7,000) − 300) × load), where load is
  `HOUR_LOAD` blended linearly from one hour's value to the next (no step at the hour boundaries): lunch 11–13h
  peaks, 2–4h sits at the min. The Poisson noise has its own seeded generator; a fixed TPS (`--tps`, Set TPS)
  skips both. Fraud is added on top and not counted, so a tick always sends a bit more than its throughput.
- **txn_type**: mix per persona, TRANSFER always the most common and BILL_PAY the least
  (e.g. retirees withdraw more, students top up more).
- **channel / counterparty** follow the txn_type (WITHDRAWAL → ATM, PAYMENT → POS/QR/MOBILE + P2M, …).
- **amount**: log-normal around `avg_amount_7d` × a per-type multiplier, capped at 45M VND.
- **P2P target**: 70% one of the account's `familiar_account`, otherwise a random account.
- **card_type**: Credit for 30% of PAYMENTs, Debit otherwise.
- **behavior**: session ≥ 8s, failed login/PIN counts 0–2. Normal traffic never has a new or jailbroken
  device, so no rule fires on it.
- **noise** (`noise.py`, ~3% of normal txs): legit but unusual traffic, so the ML layer can't rely on one signal
  (the training data is generated by this same engine, so it has it too):
  - `TRAVEL`: 0.7% of accounts per day leave on a 1–3 day trip to another city: GPS there + another IP prefix.
    They make no transaction while on the way (500 km/h), so the jump stays under IMPOSSIBLE_TRAVEL.
  - `PIN_FAIL`: 1% of txs come after 3 wrong PINs.
  - `BIG_PURCHASE`: 1% of TRANSFER / PAYMENT / BILL_PAY at 15–60× `avg_amount_30d` (car, tuition, deposit), the
    same range as ML fraud.

## Fraud scenarios

Fraud is added on top of the normal count at `FRAUD_RATIO_BY_HOUR[local hour]`: 2–3% at night (0–5h, owners
asleep), 0.3–0.5% during the day. `SCENARIO_MIX` picks the patterns per period: nights lean to account takeover
(BRUTE_FORCE, NEW_DEVICE, RAPID_FANOUT, …), days to scams paying a mule (BLACKLISTED_TARGET). Multi-tx scenarios
are picked less often so the mix is a share of fraud txs, not of scenario runs.

| `fraud_pattern` | Shape | Layer |
|---|---|---|
| `HIGH_AMOUNT_SINGLE` | one transfer of 1–2B VND | Rule (BLOCK, amount > 1B) |
| `JAILBROKEN_DEVICE` | transfer with `is_jailbroken = true` | Rule (BLOCK) |
| `SHORT_SESSION` | transfer with `session_duration` 1–6.5s | Rule (ALERT, < 7s) |
| `NEW_DEVICE` | transfer with `is_new_device = true` | Rule (ALERT) |
| `BLACKLISTED_TARGET` | transfer to a random `BL_ACC_xxxxx` receiver (not in the pool, 1–14 days old) | CEP |
| `IMPOSSIBLE_TRAVEL` | 2 transfers 1–5 min apart, the 2nd ≥ 1.5 × 900 km/h away with another IP prefix (only the 2nd is fraud) | CEP |
| `RAPID_FANOUT` | 5 transfers of 50–300M VND to 5 receivers within 2 min | CEP |
| `BRUTE_FORCE` | a tx with `failed_login_count` or `failed_pin_count` ≥ 3, then 30–180s later a transfer of 20–100M VND (both txs are fraud) | CEP |
| `SOFT_TAKEOVER` | 1 transfer to a mule; new device (85%), foreign IP (75%), 15–40× `avg_amount_30d` (80%) | ML |
| `SCAM_TRANSFER` | 1–3 transfers 5–40 min apart to the same mule from the owner's own device, session 3–10 min (80%), 15–60× (80%); day only | ML |
| `CARD_TAKEOVER` | 3–8 card payments 10–50 min apart at the fraudsters' merchants (gold / betting / shops, by victim persona), Credit (80%), 3–15 km from home (70%), 15–25× (75%) | ML |
| `NEAR_BRUTE_FORCE` | 1 transfer after 1–2 wrong PINs (90%), new device (80%), 15–40× (80%) | ML |
| `SLOW_DRAIN` | 3–4 transfers 10–45 min apart to different mules, foreign IP (50%), 15–30× (80%) | ML |

ML patterns are the ones `ml-training` teaches the model (same shapes as `generate_training_data.ipynb`). They stay
under every Rule/CEP threshold, receivers are the fraudsters' mules and 300 merchants. Mules work in campaigns
(`MuleRing`): 3 are active at a time, each collects from many victims for 6–12h and is then replaced by a fresh id
(`ACC_90000`–`ACC_98999`, cycled), so an active mule receives ~15 P2P transfers in 3h against ~1 for an ordinary
account. Merchants are `ACC_99000`–`ACC_99299` (`MER_99000`–`MER_99299`). All are ordinary-looking ids outside the
pool, so the id doesn't give the label away (it is only in `raw_transactions.fraud_pattern`). Each signal only
shows up with some probability, and victims are picked by persona (`VICTIM_PERSONA_WEIGHTS`: retirees for scams,
employees for lost cards). Txs of a multi-tx pattern that fall after the current tick are held back and sent with
the tick they belong to. ML patterns with a new device still trip the `NEW_DEVICE` rule (ALERT) before ML.
Victims with a trip within 12h are skipped (a home-located fraud tx next to a far-away trip tx would look like
impossible travel).

Each generated tx also carries `fraud_event_id` (-1 = not fraud) and `noise`: labels like `is_fraud`, never sent
to Kafka.

Labels say who made the transaction (fraudster or owner), not what a detector can catch.

## Rules published at startup

Sent to `rules-updates` before the first transaction: the dashboard's rule set (its Fraud rules editor passes it as
`GEN_RULES`), or by default `DEFAULT_RULES` in `settings.py`:

| rule_id | field | operator | value / threshold | action |
|---|---|---|---|---|
| `HIGH_AMOUNT_SINGLE` | `amount` | GT | 1,000,000,000 | BLOCK |
| `JAILBROKEN_DEVICE` | `is_jailbroken` | EQ | `"true"` | BLOCK |
| `SHORT_SESSION` | `behavior.session_duration` | LT | 7 | ALERT |
| `NEW_DEVICE` | `is_new_device` | EQ | `"true"` | ALERT |

## Run

The generator runs on the AWS stack-node, inside the `dashboard-be` image (`/app/generator`); there is no local run.

Seed the account pool once, from the laptop (writes `s3://<bucket>/seed/accounts.parquet` + `fraud.accounts`), then
load it into Redis on the node. The seed holds 3M accounts (`ACC_00000` .. `ACC_2999999`, in id order, ~115 MB,
~25 s to build; Redis ~1.1 GB, ~30 s to load); a run uses the first `GEN_ACTIVE_ACCOUNTS` of them. Familiar accounts
are drawn inside blocks of 20,000, so the demo's first 20,000 accounts are a closed pool. ML fraud receivers (mules,
fraud merchants) are numbered above the pool (`ACC_3000000..`).

```bash
pip install -r requirements.txt
AWS_PROFILE=fraud-detection python -m src.generator.pool
# on the node:  docker compose --env-file /etc/fraud/instance.env run --rm redis-init
```

**From the dashboard** (`infra/scripts/tunnel.sh dashboard`, tab Transaction Generator): `dashboard-be` runs
`python -m src.main` as a child process and passes the run parameters as environment variables, read by
`settings.py`. By hand on the node: `docker exec -it -w /app/generator dashboard-be python -m src.main --days 1`.
Tests: `pip install pytest && pytest -q tests` (clock speeds, load interpolation, Poisson noise, pool ids).

| Variable | Default | Meaning |
|---|---|---|
| `GEN_TICKS_PER_DAY` | 60 | speed: 60 = demo (1 simulated day per real minute), 21600 = benchmark 6h (1 day per 6 real hours). Must divide 86,400 |
| `GEN_START_DATE` | next simulated midnight | `YYYY-MM-DD`, the run starts at that local midnight. **Required** at a speed other than 60 |
| `GEN_ACTIVE_ACCOUNTS` | 20000 | accounts of the seed the run uses (a multiple of 20,000, or all of it) |
| `GEN_NUM_ACCOUNTS` | 3000000 | size of the seed (`python -m src.generator.pool`) |
| `GEN_MIN_TPS` / `GEN_MAX_TPS` | 300 / 7000 | the hourly throughput curve's low / peak |
| `GEN_FRAUD_SCALE` | 1.0 | multiplies `FRAUD_RATIO_BY_HOUR` (night / day shape kept) |
| `GEN_SEED` | 42 | random seed |

Options: `--days N` (N simulated days = N × `GEN_TICKS_PER_DAY` ticks) or `--ticks N`, `--tps N` (fixed), `--warmup N`
(real seconds before the run, not recorded: 10 at demo speed, 120 at another).

**Benchmark 6h** (1 simulated day in 6 real hours, ~34.8M tx and ~194K fraud on the 3M pool, peak 3,000 tps):
from the dashboard pick *Benchmark 6h* (it fills these presets in), or by hand on the node:

```bash
infra/scripts/up.sh stack --hours 8 --on-demand        # from the laptop: the run + warmup + margin
docker exec -it -w /app/generator \
  -e GEN_TICKS_PER_DAY=21600 -e GEN_START_DATE=2031-06-01 -e GEN_ACTIVE_ACCOUNTS=3000000 \
  -e GEN_MIN_TPS=120 -e GEN_MAX_TPS=3000 \
  dashboard-be python -m src.main --days 1 --warmup 120
```

Each `[sent]` line shows `gen=` (ms to build the tick, in the generator thread) and `send=` (ms to produce it to
Kafka); a `[WARN] tick overran` means the generator could not keep 1 tick per second. Measured on a laptop, 3M
accounts, fixed 4,000 tps for 5 minutes: no overrun, gen ~230 ms and send ~260 ms per tick (p99 ~780 ms). The pool is
moved out of Python's cyclic GC once loaded (`gc.freeze()`): its full passes over 3M accounts stalled ticks by ~5 s.

A custom start date drops the "a later run always starts later" guarantee of the simulated clock: the dashboard
rejects dates before the end of the previous run + 6h (read from the Iceberg metadata). Set `GEN_START_DATE` by hand
with the same care.

**Every run starts from an empty pipeline** (`infra/fresh_run.py`): it cancels `DecisionAggregatorJob`, recreates
the Kafka topics and resubmits the `decision-aggregator` jar (uploaded to Flink when the node starts) with empty
state. The Iceberg tables keep every run; runs are told apart by their simulated window. The account pool is kept.

```
[rules] published 4 rules
[run] simulated start 2026-11-13T00:00:00+07:00
[tps] hourly curve 300-7000 — type a TPS or 'auto' + Enter (or write it to /tmp/tps_control)
[sent] normal=  300  fraud=  2  total=302  total_fraud=2  sim=2026-11-12T17:23:59.120Z  queue=5
```

**Warmup**: before the run, the generator sends `WARMUP_TICKS` (10) ticks of normal traffic stamped just before
`START_DATE` (20:00–24:00 the day before) with Kafka header `x-warmup: 1`. Flink decides them like any other
transaction (JIT, connections, CEP state warm up) but drops the decisions before its Iceberg sinks, and the
generator sends no `raw-transactions` copy of them — so they never show up in the dashboard, the Athena-backed
Grafana panels or the evaluation reports. Prometheus panels (Flink records/s, Kafka lag, CPU) do show the warmup
load. `--warmup 0` skips it.

**Fix the throughput live** (benchmarks): "Set TPS" in the dashboard (`POST /api/generator/tps`), a number + Enter on
stdin (`auto` goes back to the hourly curve), or `docker exec dashboard-be sh -c "echo 2000 > /tmp/tps_control"`.
It applies after the ~5 ticks already buffered.

**Inject a malformed message** (DLQ demo): "Inject" in the dashboard (`POST /api/generator/bad`) or `bad <CASE>` + Enter
on stdin. It goes to `transactions` (not `raw-transactions`) with the next recorded tick, built from that tick's last
transaction with a new `tx_id` (`src/generator/bad_messages.py`):

| Case | Flink | dlq-tool |
|---|---|---|
| `OVERFLOW_AMOUNT` (amount = 2^64 − 1) | `MAPPING_ERROR` (above Java's long) | schema OK → replayed ×3 → dropped "still failing after 3 replays" |
| `AMOUNT_AS_STRING` (`"<amount>.7"`) | `SCHEMA_VIOLATION` | `round_amount` fixes it → replayed once → decided (recovered) |
| `MISSING_FIELD` (no `channel`) | `SCHEMA_VIOLATION` | still invalid → dropped at once |
| `TRUNCATED_JSON` | `INVALID_JSON` | not JSON → dropped at once |

**Evaluate** through Athena once Flink has committed the last rows (next checkpoint, ~60 s). At the end of a run the
generator prints the window to pass (simulated + wall clock):

```bash
python -m src.reports.latency    --start <sim start> --end <sim end> --real-start <t0> --real-end <t1>
python -m src.reports.fraud_eval --start <sim start> --end <sim end> --real-start <t0> --real-end <t1>
```

Both filter the run's simulated window and its `produced_at` hours (the partition column), so Athena only reads that
run's partitions. Without `--real-start/--real-end` the `produced_at` range is derived from the simulated clock, which
is only right for a run on the default start date. Latency is mainly `decided_at − kafka_at`; `produced_at − decided_at`
is shown second.

**Stop** with Stop in the dashboard, or `Ctrl+C` by hand: pending Kafka messages are flushed.
