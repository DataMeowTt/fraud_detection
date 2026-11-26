# DLQ Tool

Service that runs alongside the Flink job and replays its dead-lettered transactions automatically:
every record in `transactions-dlq` is fixed, re-validated and sent back to `transactions`, up to 3
times. A record that still fails is dropped. It also has a read-only `inspect` command for looking
at the DLQ topics.

## How records get here

`DecisionAggregatorJob` never drops a bad message and never crashes on one. It writes a
`DlqRecord` (raw payload + where it came from + why it failed) to Kafka and, for the
`Fraud Detection — DLQ` Grafana dashboard, to the Iceberg table `fraud.dlq_records`:

| Topic | Written by | Contains |
|---|---|---|
| `transactions-dlq` | Flink | transactions that failed to deserialize (`DESERIALIZE`) or to evaluate in Rules/CEP (`PROCESS`) |
| `rules-updates-dlq` | Flink | rule updates that failed to deserialize (inspect only — not replayed) |

`errorType` is one of `INVALID_JSON`, `SCHEMA_VIOLATION`, `MAPPING_ERROR`, `PROCESSING_ERROR`;
`attempt` is how many times the record has already been replayed (from the `x-dlq-attempt` header).

## Running

It starts with the stack (`dlq-tool` service in `infra/aws/docker-compose.yml`, `restart: unless-stopped`).
Follow it with `docker logs -f dlq-tool`.

Locally, against a running stack:

```bash
pip install -r requirements.txt
python -m src.main run
```

Defaults: `KAFKA_BOOTSTRAP_SERVERS=localhost:29092`, `AWS_REGION=ap-southeast-1`, `GLUE_DATABASE=fraud`,
`TRANSACTION_SCHEMA_PATH=../../schemas/transaction-schema.json`, `DLQ_TOOL_GROUP_ID=dlq-tool`.

## What `run` does with each record

It consumes `transactions-dlq` as consumer group `dlq-tool` and, for each record:

1. `attempt >= 3` → **dropped**.
2. Parse the raw payload (unparseable JSON → **dropped**).
3. Apply every fix in `src/fixes.py`, in order, and restamp `produced_at` (a replay is a new produce).
4. Validate against `schemas/transaction-schema.json`. Still invalid → **dropped** (replaying it
   would only fail the same way).
5. Valid → produced to `transactions` with header `x-dlq-attempt = attempt + 1`. If it fails again in
   Flink it comes back to the DLQ with that attempt count.

The offset is committed only after the replay is acknowledged by Kafka; if it isn't, the service exits
without committing and Docker restarts it, so the record is handled again rather than lost.

**Dropped** means the record is not sent anywhere: its offset is committed, and Kafka deletes it from
`transactions-dlq` when the topic's retention expires (broker default, 7 days). A copy is written to
`fraud.dlq_records` (pyiceberg append, committed before the Kafka offset) with `dlq_topic = 'transactions-dlq-parked'` and `[parked: <reason>]`
prefixed to `errorMessage`, so the DLQ dashboard's "Dropped by dlq-tool" panel counts them. Iceberg rows
are never deleted by this tool.

Fixes (`src/fixes.py`) — add a new named function to `FIXES` for a new kind of bad data:

| Fix | Does |
|---|---|
| `normalize_account_ids` | `source_account.source_account_id` / `target_account.target_account_id`: `acc_123`, `ACC2_00123`, `bl_acc_7` → `ACC_00123`, `ACC_00123`, `BL_ACC_00007` |
| `round_amount` | whole VND (Flink maps `amount` to a long); numeric strings → numbers |
| `normalize_timestamp` | any ISO-8601-ish `event_timestamp` → UTC, ms precision, `Z` |
| `drop_unknown_fields` | removes fields the schema doesn't declare, at every level |

## Inspect (read-only)

```bash
python -m src.main inspect                                  # transactions-dlq
python -m src.main inspect --topic rules-updates-dlq
python -m src.main inspect --error-type SCHEMA_VIOLATION --sample 10
```

Filters: `--error-type`, `--stage`, `--tx-id`, `--since`/`--until` (ISO-8601, on `failedAt`), `--limit`.
Counts per `errorType`, the most frequent error messages, and full sample records with their source
topic/partition/offset. Reads the whole topic with a throwaway consumer group, so it also shows records
`run` has already handled that retention hasn't deleted yet.

## Notes

- **Late events**: a replayed transaction keeps its original `event_timestamp` but reaches CEP
  after newer transactions of the same account, so per-account sequence patterns (e.g.
  `IMPOSSIBLE_TRAVEL` compares against the most recent location, not the one just before it in
  time) may score it differently than in-order arrival would have.
- **At least once**: a crash between the replay and the commit replays that record again.

## Tests

```bash
pip install pytest
python -m pytest tests
```
