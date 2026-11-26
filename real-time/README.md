# Fraud Detection Platform

A real-time fraud detection platform for banking transactions, built as a learning project in
stream processing with Apache Flink. Transactions are ingested through Kafka, evaluated by the Rules,
CEP and ML engines, and decided as `APPROVED` / `ALERT` /
`BLOCK` within sub-second latency. The full functional and performance requirements are defined
in [`TASK.md`](TASK.md).

![Architecture](docs/diagrams/architecture.png)

## Documentation

- [`docs/architecture/system-overview.md`](docs/architecture/system-overview.md) — components,
  topology, key design decisions
- [`docs/architecture/component-design.md`](docs/architecture/component-design.md) — per-engine
  design (Rules, CEP, ML, Decision Engine)
- [`docs/architecture/data-flow.md`](docs/architecture/data-flow.md) — end-to-end transaction and
  rule-update trace

## Tech Stack

| Layer | Technology |
|---|---|
| Ingestion | Apache Kafka (3-broker cluster) |
| Stream Processing | Apache Flink 1.20 (Java 17) |
| Analytics Store | ClickHouse |
| Model Storage | MinIO |
| Feature Store (ML account profiles) | Redis + RedisInsight UI (http://localhost:5540) |
| Monitoring | Prometheus + Grafana |
| Traffic Generation / Evaluation | Python |
| ML Training | XGBoost (offline, `../ml-training/notebooks/train_model.ipynb`) |

## Repository Layout

```
flink-jobs/                Java/Maven multi-module Flink job
  common/                  shared models, (de)serializers
  rule-engine/             Rules Engine (Broadcast State Pattern)
  cep-engine/              CEP Engine (3 sequence-based fraud patterns)
  ml-scoring/              feature extraction (account profile from Redis) + XGBoost scoring
  decision-aggregator/     job entry point, decision pipeline, sinks

services/
  dlq-tool/                service that fixes + replays dead-lettered messages, drops them after 3 tries

benchmarks/                stress test (throughput ramp + latency/backpressure report)
infra/                     docker-compose stack, ClickHouse/Grafana/Prometheus/Kafka config
scripts/                   host-level automation (start/stop/reset/benchmark)
schemas/                   JSON Schemas for the Kafka message formats
docs/                      architecture docs, runbooks, diagrams
```

## Quickstart

```bash
pip install -r requirements.txt

make up                      # docker compose up + build + submit the Flink job
make benchmark                # optional: run the stress test (see benchmarks/)
make down                      # truncate ClickHouse + docker compose down
make reset                      # wipe ClickHouse/Kafka/checkpoints and resubmit fresh
make redis-load                 # reload fraud_detection.accounts into Redis (after seeding / re-seeding the pool)
```

`docker compose up` also loads the account pool into Redis (`redis-init`), if it is already seeded. The first time,
seed the pool from `../transaction-generator`, then run `make redis-load`.

Run `make` with no arguments to list all available targets. See
[`../transaction-generator/README.md`](../transaction-generator/README.md) (a separate project with
its own docker compose, at the repo root) for seeding the account pool and generating labelled transaction traffic, and
[`../ml-training/README.md`](../ml-training/README.md) for the fraud-scoring model, and [`services/dlq-tool/README.md`](services/dlq-tool/README.md) for
handling messages the Flink job dead-lettered.

## Testing

```bash
cd flink-jobs && mvn test
```

`RuleEngineTest` (rule-update latency) requires a live Kafka + Flink + ClickHouse stack and is
skipped unless `RUN_LIVE_INTEGRATION_TESTS=true` is set.
