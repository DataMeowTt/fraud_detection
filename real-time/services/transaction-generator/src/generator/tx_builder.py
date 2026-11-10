import random
import uuid
from datetime import datetime

from src.config.settings import (
    CHANNEL_PAYMENT_METHODS, CHANNELS, CHANNEL_WEIGHTS,
    PIN_RETRY_WEIGHTS, SESSION_DURATION_MEAN_SEC, SESSION_DURATION_STD_SEC,
    TX_LOCATION_JITTER_DEG,
)


def format_timestamp(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def make_transaction_amount(source: dict) -> float:
    mu = source["avg_amount"]
    return max(50_000, round(random.gauss(mu, mu * 0.15), -3))


def pick_channel_and_payment_method() -> tuple[str, str]:
    channel = random.choices(CHANNELS, weights=CHANNEL_WEIGHTS)[0]
    methods, weights = CHANNEL_PAYMENT_METHODS[channel]
    payment_method = random.choices(methods, weights=weights)[0]
    return channel, payment_method


def make_location(source: dict) -> dict:
    lat = source["home_lat"] + random.uniform(-TX_LOCATION_JITTER_DEG, TX_LOCATION_JITTER_DEG)
    lon = source["home_lon"] + random.uniform(-TX_LOCATION_JITTER_DEG, TX_LOCATION_JITTER_DEG)
    return {
        "lat": round(lat, 6),
        "lon": round(lon, 6),
        "ip_address": f"{source['home_ip_prefix']}.{random.randint(1, 254)}",
    }


def make_device(source: dict) -> dict:
    return {
        "device_id": source["device_id"],
        "os_version": source["device_os_version"],
        "is_rooted_jailbroken": source["device_is_rooted"],
    }


def make_behavioral_raw() -> dict:
    pin_retry_count = random.choices(
        list(PIN_RETRY_WEIGHTS.keys()), weights=list(PIN_RETRY_WEIGHTS.values())
    )[0]
    session_duration = max(0.5, round(random.gauss(SESSION_DURATION_MEAN_SEC, SESSION_DURATION_STD_SEC), 1))
    return {
        "pin_retry_count": pin_retry_count,
        "session_duration_sec": session_duration,
    }


def make_transaction(source: dict, target: dict, event_dt: datetime) -> dict:
    channel, payment_method = pick_channel_and_payment_method()

    return {
        "tx_id": f"tx_{uuid.uuid4().hex}",
        "simulation_timestamp": format_timestamp(event_dt),
        "source_account_id": source["account_id"],
        "target_account_id": target["account_id"],
        "amount": make_transaction_amount(source),
        "channel": channel,
        "payment_method": payment_method,
        "location": make_location(source),
        "device": make_device(source),
        "behavioral_raw": make_behavioral_raw(),
    }
