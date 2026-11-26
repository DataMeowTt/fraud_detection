import random
import uuid
from datetime import datetime, timezone

from src.settings import (
    FAILED_LOGIN_WEIGHTS, FAILED_PIN_WEIGHTS, MIN_NORMAL_SESSION, SESSION_MEDIAN_SEC, SESSION_SPREAD,
    TX_LOCATION_JITTER_DEG,
)


def pick(weights: dict):
    return random.choices(list(weights), weights=list(weights.values()))[0]


def format_timestamp(dt: datetime) -> str:
    dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def account_target(account: dict) -> dict:
    return {"target_account_id": account["account_id"], "merchant_id": None, "mcc": None}


def merchant_target(merchant: dict) -> dict:
    return {**account_target(merchant), "merchant_id": merchant["merchant_id"], "mcc": merchant["mcc"]}


def home_location(account: dict) -> dict:
    return {
        "gps_lat":   round(account["home_lat"] + random.uniform(-TX_LOCATION_JITTER_DEG, TX_LOCATION_JITTER_DEG), 6),
        "gps_lon":   round(account["home_lon"] + random.uniform(-TX_LOCATION_JITTER_DEG, TX_LOCATION_JITTER_DEG), 6),
        "ip_prefix": account["home_ip_prefix"],
    }


def normal_behavior() -> dict:
    session = random.lognormvariate(0, SESSION_SPREAD) * SESSION_MEDIAN_SEC
    return {
        "session_duration":   round(max(MIN_NORMAL_SESSION, session), 1),
        "failed_login_count": pick(FAILED_LOGIN_WEIGHTS),
        "failed_pin_count":   pick(FAILED_PIN_WEIGHTS),
    }


def build_tx(*, event_dt: datetime, amount: int, txn_type: str, channel: str, source: dict,
             counterparty_type: str, target: dict, card_type: str = "Debit", location: dict | None = None,
             behavior: dict | None = None, is_new_device: bool = False, is_jailbroken: bool = False,
             fraud_pattern: str | None = None) -> dict:
    return {
        "tx_id":           f"tx_{uuid.uuid4().hex}",
        "event_timestamp": format_timestamp(event_dt),
        "amount":          amount,
        "txn_type":        txn_type,
        "channel":         channel,
        "source_account": {
            "source_account_id": source["account_id"],
            "card_type":         card_type,
        },
        "counterparty_type": counterparty_type,
        "target_account":    target,
        "is_new_device":     is_new_device,
        "is_jailbroken":     is_jailbroken,
        **(location or home_location(source)),
        "behavior":          behavior or normal_behavior(),
        # ground-truth labels: only on the raw-transactions topic, never on "transactions"
        "is_fraud":          fraud_pattern is not None,
        "fraud_pattern":     fraud_pattern or "NONE",
    }
