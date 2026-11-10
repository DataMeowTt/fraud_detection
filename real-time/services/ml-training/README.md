# ML Training

Offline pipeline that trains the XGBoost fraud-scoring model consumed by `FraudScorer`
(`flink-jobs/ml-scoring`) at runtime. This directory is not part of the streaming path — it
produces a model artifact that gets uploaded to MinIO and loaded once when the Flink job starts.

## Pipeline

1. **`train.py`** — generates a labelled dataset with `services/transaction-generator`'s own code
   (same 20k account pool, same normal traffic and fraud scenarios, same event-time ordering the
   Flink job sees: 4 simulated days at 3,000 TPS, ~260k transactions), computes the eleven model
   features exactly like `FeatureExtractor.extract()`, trains an XGBoost classifier on an 80/20
   split by source account, evaluates it (precision, recall, F1, ROC-AUC, PR-AUC, recall per
   `fraud_pattern`), and saves the booster to `data/model_detection.json`. It prints the
   F1-optimal threshold to use as `ML_FRAUD_THRESHOLD` (the `FraudScorer` default).
2. **Upload** — `minio-init` in `infra/docker-compose.yml` copies `data/model_detection.json` to
   the `ml-models` bucket on every `docker compose up`. `export_ml.py` does the same by hand
   against a running stack. Restart the Flink job afterwards so `FraudScorer.open()` reloads it.

`BLACKLISTED_TARGET` fraud is indistinguishable from normal traffic in these features (only the
target account differs), so the model doesn't catch it — that pattern is the Rules engine's job.

## Feature Schema

The model consumes exactly eleven features, in this order, and it must stay in sync with
`FeatureExtractor.extract()` in `flink-jobs/ml-scoring`:

`amount`, `hour_of_day`, `avg_amount_24h`, `log_amount_ratio_24h`, `tx_count_1h`, `tx_count_3h`,
`time_since_last_tx_sec`, `distance_from_last_km`, `pin_retry_count`, `session_duration_sec`,
`is_rooted_jailbroken`

Any change to this list or its order must be mirrored in `FeatureExtractor.java` (and its
`NUM_FEATURES`), or online scoring will silently misalign feature values with what the model was
trained on.

## Setup

```bash
pip install -r requirements.txt
python train.py
```
