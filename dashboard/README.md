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
| Model Health | **Demo data** — the ML layer is disabled for now |

```
FE (React + Vite, :5173)  ──/api──►  BE (FastAPI, :8000)  ──HTTP──►  ClickHouse :8123 (fraud_detection)
```

## Layout

```
BE/
  app.py                FastAPI app: CORS + one router per screen
  clickhouse.py         query() over ClickHouse's HTTP API
  sim_window.py         simulated-time window + chart bucket size for a request
  sql.py                shared SQL fragments (detector label, window filter, buckets)
  routes/               system (health, clock), overview, intelligence, rules, alerts, accounts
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

Needs the real-time stack's ClickHouse running (`cd real-time/infra && docker compose up -d clickhouse`).

```bash
# backend
cd dashboard/BE
pip install -r requirements.txt
uvicorn app:app --port 8000          # CLICKHOUSE_URL defaults to http://localhost:8123

# frontend (another terminal)
cd dashboard/FE
npm install
npm run dev                          # http://localhost:5173, proxies /api to :8000
```

Business charts use **simulated time** (`decision_transactions.event_time`, the transaction's `event_timestamp`),
not wall-clock time: the generator replays 24 simulated minutes per real second (one day per minute). Every generator run starts
from an empty pipeline, so ClickHouse always holds one run. The header shows the run's simulated clock and
switches between the whole run (default) and the last 6h / 1d / 7d of simulated time; it also pauses the
10s auto-refresh. Latency stays in real time (Grafana).
