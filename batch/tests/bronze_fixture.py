"""Synthetic Bronze tables (same columns/types as infra/iceberg/create_tables.py) in a local Iceberg catalog."""
import random
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from fraud_batch.domain import FEATURES, INTENDED_LAYER

RAW = ("tx_id string, event_timestamp timestamp, produced_at timestamp, amount decimal(18,2), txn_type string, "
       "channel string, source_account_id string, card_type string, counterparty_type string, "
       "target_account_id string, merchant_id string, mcc string, is_new_device boolean, is_jailbroken boolean, "
       "gps_lat double, gps_lon double, ip_prefix string, session_duration float, failed_login_count int, "
       "failed_pin_count int, is_fraud boolean, fraud_pattern string")
DECISION = ("tx_id string, source_account_id string, target_account_id string, amount decimal(18,2), "
            "rule_hit string, cep_pattern string, ml_score float, event_time timestamp, produced_at timestamp, "
            "decided_at timestamp, decision string, kafka_at timestamp")
ENRICHED = "tx_id string, produced_at timestamp, " + ", ".join(f"{f} float" for f in FEATURES) + ", ml_score float"
DLQ = ("dlq_topic string, source_topic string, `partition` int, `offset` long, stage string, error_type string, "
       "error_message string, tx_id string, attempt int, raw_payload string, failed_at timestamp")
ACCOUNTS = ("account_id string, avg_amount_24h long, avg_amount_7d long, avg_amount_30d long, home_lat double, "
            "home_lon double, home_ip_prefix string, account_age long, persona string, kyc_level string, "
            "kyc_status string, familiar_account array<string>")

PERSONAS = ["STUDENT", "EMPLOYEE", "MERCHANT", "RETIREE"]
SIM_START = datetime(2026, 3, 1, tzinfo=timezone(timedelta(hours=7)))


def accounts(n: int = 200):
    rng = random.Random(1)
    return [(f"ACC_{i:05d}", 1_000_000, 1_000_000, 1_000_000, 21.03 + rng.uniform(-.1, .1),
             105.85 + rng.uniform(-.1, .1), "14.232.208", rng.choice([10, 100, 1000]), rng.choice(PERSONAS),
             rng.choice(["BASIC", "BIOMETRIC_VERIFIED"]), "VERIFIED",
             [f"ACC_{(i + k) % n:05d}" for k in (1, 2, 3)]) for i in range(n)]


def transactions(day_start_utc: datetime, n: int = 3000, seed: int = 7, n_accounts: int = 200):
    """raw, decision, enriched rows for n txs produced within the 24 h after day_start_utc."""
    rng = random.Random(seed)
    patterns = list(INTENDED_LAYER)
    raw, dec, enr = [], [], []
    for i in range(n):
        produced = day_start_utc + timedelta(seconds=rng.uniform(0, 86_399))
        event = SIM_START + timedelta(minutes=24 * (produced - day_start_utc).total_seconds())
        fraud = rng.random() < 0.05
        pattern = rng.choice(patterns) if fraud else None
        layer = INTENDED_LAYER.get(pattern)
        src = f"ACC_{rng.randrange(n_accounts):05d}"
        p2p = rng.random() < 0.6
        target = (f"ACC_{90000 + rng.randrange(5):05d}" if fraud and p2p else
                  f"ACC_{rng.randrange(n_accounts):05d}" if p2p else None)
        merchant = None if p2p else f"MER_{rng.randrange(20):05d}"
        amount = Decimal(rng.randrange(10_000, 50_000_000))
        tx_id = f"tx_{seed}_{i}"
        raw.append((tx_id, event, produced, amount, "TRANSFER" if p2p else "PAYMENT", "MOBILE", src,
                    "Debit" if p2p else rng.choice(["Debit", "Credit"]), "P2P" if p2p else "P2M", target, merchant,
                    None if p2p else rng.choice(["5411", "7995", "5944"]), False, False,
                    21.03, 105.85, "14.232.208", 30.0, 0, 0, fraud, pattern))
        # detection: the intended layer catches most of its fraud, ML misses more
        caught = fraud and rng.random() < (0.97 if layer in ("RULE", "CEP") else 0.7)
        false_alarm = not fraud and rng.random() < 0.01
        rule = pattern if caught and layer == "RULE" else None
        cep = pattern if caught and layer == "CEP" else None
        reaches_ml = rule is None and cep is None
        score = (rng.uniform(0.6, 1.0) if caught or false_alarm else rng.uniform(0, 0.5)) if reaches_ml else None
        decision = "BLOCK" if caught or false_alarm else "APPROVED"
        kafka_at = produced + timedelta(milliseconds=rng.uniform(1, 20))
        decided = kafka_at + timedelta(milliseconds=rng.uniform(5, 400 if reaches_ml else 50))
        if rng.random() < 0.001:
            continue  # lost decision: raw without decision
        dec.append((tx_id, src, target, amount, rule, cep, score, event, produced, decided, decision, kafka_at))
        if reaches_ml:
            # tx_count_1h: ~30% missing; target_receiving_3h: null outside P2P, as in Flink
            values = {f: rng.random() if f != "tx_count_1h" or rng.random() > .3 else None for f in FEATURES}
            values.update(is_p2p=float(p2p), target_receiving_3h=rng.random() if p2p else None)
            enr.append((tx_id, produced, *[values[f] for f in FEATURES], score))
    return raw, dec, enr


def create(spark, db: str, day_start_utc: datetime, n: int = 3000, duplicate_decisions: int = 5):
    raw, dec, enr = transactions(day_start_utc, n)
    dec += dec[:duplicate_decisions]  # AT_LEAST_ONCE replays
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{db}")
    for name, schema, rows in [("raw_transactions", RAW, raw), ("decision_transactions", DECISION, dec),
                               ("enriched_transactions", ENRICHED, enr), ("accounts", ACCOUNTS, accounts())]:
        spark.createDataFrame(rows, schema).writeTo(f"lake.{db}.{name}").createOrReplace()
    dlq = [("transactions-dlq", "transactions", 0, 1, "DESERIALIZE", "INVALID_JSON", "bad", None, 1, "{",
            day_start_utc + timedelta(hours=3))]
    spark.createDataFrame(dlq, DLQ).writeTo(f"lake.{db}.dlq_records").createOrReplace()
    return raw, dec, enr
