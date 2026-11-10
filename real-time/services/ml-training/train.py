"""Train the XGBoost fraud-scoring model loaded by FraudScorer (flink-jobs/ml-scoring).

Training data comes straight from services/transaction-generator (same account pool, same
normal/fraud scenarios, same event-time ordering the Flink job sees), and features are computed
exactly like FeatureExtractor.extract(): per source account, in arrival order, from the history
seen *before* the current transaction.
"""
import math
import random
import sys
from collections import defaultdict, deque
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
from sklearn.metrics import average_precision_score, precision_recall_curve, roc_auc_score
from xgboost import XGBClassifier

GENERATOR_DIR = Path(__file__).resolve().parent.parent / "transaction-generator"
sys.path.insert(0, str(GENERATOR_DIR))

from src.config.settings import START_DATE, WINDOWS  # noqa: E402
from src.generator.account_pool import build_account_pool  # noqa: E402
from src.generator.engine import generate  # noqa: E402

# must match FeatureExtractor.extract() order
FEATURES = [
    "amount", "hour_of_day", "avg_amount_24h", "log_amount_ratio_24h",
    "tx_count_1h", "tx_count_3h", "time_since_last_tx_sec",
    "distance_from_last_km", "pin_retry_count", "session_duration_sec",
    "is_rooted_jailbroken",
]

SEED       = 42
TPS        = 3000
SIM_DAYS   = 4
MODEL_PATH = Path(__file__).resolve().parent / "data" / "model_detection.json"

HOUR_MS = 3_600_000
DAY_MS  = 24 * HOUR_MS


def haversine_km(lat1, lon1, lat2, lon2) -> float:
    d_lat = math.radians(lat2 - lat1)
    d_lon = math.radians(lon2 - lon1)
    a = (math.sin(d_lat / 2) ** 2
         + math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(d_lon / 2) ** 2)
    return 2 * 6371.0 * math.asin(math.sqrt(a))


def to_epoch_ms(ts: str) -> int:
    return int(datetime.strptime(ts, "%Y-%m-%dT%H:%M:%S.%f%z").timestamp() * 1000)


def build_dataset():
    random.seed(SEED)
    accounts = build_account_pool()
    windows = generate([TPS], START_DATE, WINDOWS, accounts)

    history = defaultdict(deque)   # source account -> (ts_ms, amount, include_in_avg)
    last_location = {}             # source account -> (lat, lon)
    rows, labels, patterns, groups = [], [], [], []

    for _ in range(SIM_DAYS * len(WINDOWS)):
        for tx in next(windows):
            acc = tx["source_account_id"]
            ts = to_epoch_ms(tx["simulation_timestamp"])
            amount = float(tx["amount"])
            lat, lon = tx["location"]["lat"], tx["location"]["lon"]

            hist = history[acc]
            while hist and hist[0][0] < ts - DAY_MS:
                hist.popleft()

            avg_amounts = [a for _, a, include in hist if include]
            avg_24h = sum(avg_amounts) / len(avg_amounts) if avg_amounts else amount
            last_ts = max((t for t, _, _ in hist), default=0)
            prev = last_location.get(acc)

            rows.append([
                amount,
                datetime.fromtimestamp(ts / 1000, timezone.utc).hour,
                avg_24h,
                math.log1p(amount / avg_24h) if avg_24h > 0 else math.log1p(1.0),
                sum(1 for t, _, _ in hist if t >= ts - HOUR_MS),
                sum(1 for t, _, _ in hist if t >= ts - 3 * HOUR_MS),
                (ts - last_ts) / 1000.0 if last_ts > 0 else 0.0,
                haversine_km(prev[0], prev[1], lat, lon) if prev else 0.0,
                tx["behavioral_raw"]["pin_retry_count"],
                tx["behavioral_raw"]["session_duration_sec"],
                1.0 if tx["device"]["is_rooted_jailbroken"] else 0.0,
            ])
            labels.append(int(tx.get("is_fraud", False)))
            patterns.append(tx.get("fraud_pattern", "NONE"))
            groups.append(acc)

            # online, only APPROVED transactions feed the 24h average; assume detected fraud isn't approved
            hist.append((ts, amount, not tx.get("is_fraud", False)))
            last_location[acc] = (lat, lon)

    return np.array(rows, dtype=np.float32), np.array(labels), np.array(patterns), np.array(groups)


def main():
    X, y, patterns, groups = build_dataset()
    print(f"Dataset : {len(y):,} txs  |  fraud: {y.sum():,} ({y.mean()*100:.2f}%)")

    # split by source account so an account's history never leaks across train/test
    rng = np.random.default_rng(SEED)
    unique_accounts = np.unique(groups)
    rng.shuffle(unique_accounts)
    test_accounts = set(unique_accounts[: len(unique_accounts) // 5])
    is_test = np.array([g in test_accounts for g in groups])

    X_train, y_train = X[~is_test], y[~is_test]
    X_test,  y_test  = X[is_test],  y[is_test]
    print(f"Train   : {len(y_train):,} txs  |  fraud: {y_train.sum():,}")
    print(f"Test    : {len(y_test):,} txs  |  fraud: {y_test.sum():,}")

    model = XGBClassifier(
        n_estimators=500,
        max_depth=5,
        learning_rate=0.1,
        subsample=0.9,
        colsample_bytree=0.9,
        min_child_weight=5,
        scale_pos_weight=int((y_train == 0).sum() / max(1, (y_train == 1).sum())),
        eval_metric="aucpr",
        early_stopping_rounds=20,
        random_state=SEED,
    )
    model.fit(X_train, y_train, eval_set=[(X_test, y_test)], verbose=False)
    print(f"Best iteration : {model.best_iteration}")

    y_prob = model.predict_proba(X_test)[:, 1]
    precisions, recalls, thresholds = precision_recall_curve(y_test, y_prob)
    f1s = 2 * precisions[:-1] * recalls[:-1] / (precisions[:-1] + recalls[:-1] + 1e-8)
    best = int(f1s.argmax())
    threshold = float(thresholds[best])
    y_pred = y_prob >= threshold

    print(f"\nThreshold : {threshold:.4f}")
    print(f"Precision : {precisions[best]:.4f}")
    print(f"Recall    : {recalls[best]:.4f}")
    print(f"F1-Score  : {f1s[best]:.4f}")
    print(f"AUC-ROC   : {roc_auc_score(y_test, y_prob):.4f}")
    print(f"AUC-PR    : {average_precision_score(y_test, y_prob):.4f}")

    print("\nRecall by fraud_pattern (test set):")
    for pattern in sorted(set(patterns[is_test][y_test == 1])):
        mask = (patterns[is_test] == pattern) & (y_test == 1)
        print(f"  {pattern:<20} {y_pred[mask].sum():>5} / {mask.sum():>5}  ({y_pred[mask].mean()*100:6.2f}%)")

    MODEL_PATH.parent.mkdir(exist_ok=True)
    model.get_booster().save_model(str(MODEL_PATH))
    print(f"\nSaved : {MODEL_PATH}  ({MODEL_PATH.stat().st_size / 1024:.1f} KB)")
    print(f"Set ML_FRAUD_THRESHOLD={threshold:.4f} for the Flink job (FraudScorer default)")


if __name__ == "__main__":
    main()
