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
| Ingestion | Apache Kafka (1 KRaft broker on the AWS stack-node) |
| Stream Processing | Apache Flink 1.20 (Java 17) |
| Analytics Store | Apache Iceberg on S3 (Glue catalog `fraud`), queried with Athena |
| Model Storage | S3 (`models/`) |
| Feature Store (ML account profiles) | Redis + RedisInsight UI (`infra/scripts/tunnel.sh redisinsight`) |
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

infra/aws/                 docker compose of the AWS stack-node (+ start.sh); links to the configs below
infra/                     Flink image, Grafana/Prometheus config, Kafka topics script, Redis loader
schemas/                   JSON Schemas for the Kafka message formats
docs/                      architecture docs, runbooks, diagrams
```

## Quickstart

The stack runs only on AWS (no local stack): see [`../infra/README.md`](../infra/README.md).

```bash
infra/scripts/build-images.sh --push                      # from the repo root: fraud-flink, dlq-tool, dashboard-be/fe
infra/scripts/deploy.sh stack real-time/infra/aws         # compose + configs to S3
infra/scripts/up.sh stack                                 # the node starts the stack at boot (Redis loaded from seed/)
infra/scripts/tunnel.sh dashboard                         # http://localhost:8080 -> tab Transaction Generator
infra/scripts/down.sh
```

See [`../transaction-generator/README.md`](../transaction-generator/README.md) (run from the dashboard) for seeding
the account pool and generating labelled transaction traffic, and
[`../ml-training/README.md`](../ml-training/README.md) for the fraud-scoring model, and [`services/dlq-tool/README.md`](services/dlq-tool/README.md) for
handling messages the Flink job dead-lettered.

## Testing

```bash
cd flink-jobs && mvn test
```

JDK 17 (`JAVA_HOME=$(/usr/libexec/java_home -v 17)`). `RuleEngineTest` (rule-update latency) requires a live Kafka +
Flink stack (it reads the `fraud-alerts` topic) and is
skipped unless `RUN_LIVE_INTEGRATION_TESTS=true` is set.
