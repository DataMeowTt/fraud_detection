# ML Training

Offline pipeline that trains the XGBoost fraud-scoring model of the ML layer (`flink-jobs/ml-scoring`). It is not
part of the streaming path: it produces `data/model_detection.json`, which is uploaded to MinIO and loaded when the
Flink job starts.

## Pipeline

| Step | What it does | Output |
|---|---|---|
| `notebooks/generate_training_data.ipynb` | Runs `transaction-generator`'s own engine (`engine.generate()`) on a separate pool `data/account_pool.csv` (`TRN_xxxxx` ids, so the model never memorises real accounts): 1 warmup day + 7 days, all 20k accounts, the real hourly throughput (~227k tx/day), the real fraud ratio and mix (Rule, CEP and ML patterns) and the real noise (`noise.py`). | `data/training_data.csv.gz` (~1.8M rows) |
| `notebooks/train_model.ipynb` | Computes the 24 features online per account (like `FeatureExtractor`), keeps only the transactions ML actually scores (drops warmup and everything Rules / CEP catch, incl. every new-device tx: rule `NEW_DEVICE`), splits by account (20% test), tunes hyperparameters with 3-fold account-grouped CV, picks the F1-best threshold on out-of-fold scores. | `data/model_detection.json` (feature names + `threshold` attribute inside) |
| `notebooks/eda.ipynb` | Charts of both CSV files. | - |
| Upload | `minio-init` (`real-time/infra/docker-compose.yml`) copies the model to `ml-models/model_detection.json` on every `docker compose up`; `helper/export_ml.py` does it by hand. Restart the Flink job afterwards. | - |

Because the data comes from the generator itself, density-based features (`tx_count_*`, `time_since_last_tx_sec`,
`target_receiving_3h`, …) have the same distribution in training and in the real-time run (hourly-curve mode;
a fixed `--tps` benchmark shifts them).

## Features

`FEATURES` in `train_model.ipynb` = `FeatureExtractor.FEATURE_NAMES` (Flink fails at startup if the model's feature
names differ):

| Source | Features |
|---|---|
| transaction | `hour_of_day` (Vietnam time), `is_credit`, `is_gambling`, `is_jewelry`, `is_p2p`, `session_duration`, `failed_pin_count`, `failed_login_count` |
| sender state (3h + previous tx) | `tx_count_1h`, `tx_count_3h`, `same_target_count_1h`, `time_since_last_tx_sec`, `distance_from_last_km`, `ip_changed`, `credit_spend_ratio_3h` |
| receiver state | `target_receiving_3h` (P2P only, NaN otherwise) |
| account profile (Redis in Flink) | `persona_code`, `is_new_target` (`familiar_account`), `log_amount_ratio_24h / 7d / 30d` (`avg_amount_*`, refreshed end of day), `retiree_merchant_ratio`, `risky_merchant_ratio`, `new_target_ratio` |

`is_new_device` / `is_jailbroken` are not features: transactions with them never reach ML (Rules stop them first).

## Setup

```bash
pip install -r requirements.txt   # xgboost must match xgboost4j in flink-jobs/pom.xml (3.2.0)
jupyter nbconvert --to notebook --execute --inplace notebooks/generate_training_data.ipynb
jupyter nbconvert --to notebook --execute --inplace notebooks/train_model.ipynb
```
