# Fraud Operations Dashboard

Business / fraud-operations dashboard for the real-time pipeline. System health and resource
monitoring live in Grafana (`real-time/infra`, http://localhost:3000); this app covers the business side.

| Screen | Question it answers |
|---|---|
| Executive Overview | Volume, money blocked, alerts waiting, fraud catch rate, false-positive rate, unscored (DLQ) transactions |
| Fraud Intelligence | Which fraud scenarios hit, which layer (Rule / CEP) caught them, amount profile, channel risk, flagged locations |
| Rule Effectiveness | Precision, false positives and legit money stopped per rule / CEP pattern |
| Alert Queue | ALERT / BLOCK transactions with filters, investigation drawer, analyst review actions (kept in the browser) |
| Account Risk | Senders flagged most often, money flowing to blacklisted (`BL_ACC_`) accounts |
| Model Health | ML-scored transactions against the ground truth: confusion matrix, ROC / PR-AUC, score distribution, quality and latency over time |
| Batch / Gold | Output of the nightly batch (`batch/`) for a batch day picked from `fraud_gold.daily_report`: **Dashboard** (KPIs, trend across batch days, recall per fraud pattern and simulated hour, ML threshold what-if, score distribution, feature drift, mule candidates, customer segments, p99 per real hour, data quality) from the Gold marts, and **Report**: the batch's end-of-day HTML report (`s3://<bucket>/reports/daily/D.html`) |
| Transaction Generator | Start / stop a generator run: **speed** *Demo* (1 simulated day per real minute, 20,000 accounts) or *Benchmark 6h* (1 day per 6 real hours, 3M accounts, presets 120–3,000 tps, 1 day, 120 s warmup), with an estimate (tx per day, run length, end time, a warning when the node's TTL ends first), a progress bar with ETA and the generator's gen / send ms and overruns; *Benchmark 6h* can chain the batch: when the run finishes it starts a Spot batch-node for the run's day(s), which emails the outcome and powers off (status shown under the run); start date, min–max or fixed TPS, fraud × curve, days, warmup, seed; change TPS live, follow its log; **Bad messages · DLQ demo**: inject one of 4 malformed messages into the run (sent with the next tick) and follow each through Flink's DLQ, dlq-tool's replays and drop, read from `fraud.dlq_records` / `decision_transactions` (~1 min behind); **Fraud rules**: add / edit / disable / delete the Flink rule layer's rules (published to `rules-updates` at once, and by the next run). Number and boolean columns take one rule each, `amount` only `>` / `≥`; the set lives in the API process (a restart goes back to the generator's 4 defaults) |

```
FE (nginx, :8080)  ──/api──►  BE (FastAPI, :8000)  ──SQL──►  Athena ──► Iceberg on S3 (Glue database fraud)
                                                   └─ child process: transaction generator ──► Kafka, Flink REST
```

## Layout

```
BE/
  app.py                FastAPI app: CORS + one router per screen
  athena.py             query() through Athena (workgroup fraud-detection, instance role)
  lake_stats.py         per-file stats from the Iceberg metadata (time windows without a query)
  cache.py              60s cache of each route's answer
  sim_window.py         simulated-time window + chart bucket size for a request
  sql.py                shared SQL fragments (detector label, window filter, buckets)
  routes/               system (health, clock), overview, intelligence, rules, alerts, accounts, model_health,
                        generator (runs transaction-generator as a child process; GENERATOR_DIR, GENERATOR_PYTHON),
                        rule_editor (rule set in memory, published to rules-updates; passed to runs as GEN_RULES),
                        batch (fraud_gold marts + the HTML report from S3, for the Batch / Gold tab)
FE/src/
  main.jsx, App.jsx     login gate, layout and tab switching
  api/client.js         fetchJson + useApi (polling)
  lib/format.js         number / time / account formatting
  lib/theme.js          chart and badge colours
  hooks/                useAlertChime, useReviews (browser-only analyst reviews)
  components/           shared: ui (cards, badges, states), Header, Sidebar, AuditLogModal
  pages/<screen>/       one folder per screen with its own widgets
                        (model-health/ holds the simulated telemetry until ML is enabled)
```

## Run

On the AWS stack-node (`dashboard-be` + `dashboard-fe` in `real-time/infra/aws/docker-compose.yml`, images built by
`infra/scripts/build-images.sh`): `infra/scripts/tunnel.sh dashboard` → http://localhost:8080 (admin / admin).

Business charts use **simulated time** (`decision_transactions.event_time`, the transaction's `event_timestamp`),
not wall-clock time: the generator replays 24 simulated minutes per real second (one day per minute). The Iceberg
tables keep every run; the current run is the data after the last gap in simulated time. The header shows the run's
simulated clock and switches between the last 6h / 1d / 7d (default) of simulated time; it also pauses the
60s auto-refresh. Latency stays in real time (Grafana).
