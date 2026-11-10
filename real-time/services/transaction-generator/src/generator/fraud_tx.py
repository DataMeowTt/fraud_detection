import math
import random
import uuid
from datetime import datetime, timedelta

from src.config.settings import BLACKLIST_ID_PREFIX, IP_PREFIX_POOL
from src.generator.tx_builder import (
    format_timestamp, make_behavioral_raw, make_device, make_location,
    make_transaction_amount, pick_channel_and_payment_method,
)

HIGH_AMOUNT_SINGLE = "HIGH_AMOUNT_SINGLE"
BLACKLISTED_TARGET = "BLACKLISTED_TARGET"
IMPOSSIBLE_TRAVEL  = "IMPOSSIBLE_TRAVEL"
RAPID_FANOUT       = "RAPID_FANOUT"
PIN_BRUTE_FORCE    = "PIN_BRUTE_FORCE"

EARTH_RADIUS_KM       = 6371.0
IMPOSSIBLE_SPEED_KMH  = 900  


def build_fraud_tx(source, target, event_dt, amount, channel, payment_method,
                    location, device, behavioral_raw, fraud_pattern, is_fraud=True):
    return {
        "tx_id": f"tx_{uuid.uuid4().hex}",
        "simulation_timestamp": format_timestamp(event_dt),
        "source_account_id": source["account_id"],
        "target_account_id": target["account_id"],
        "amount": amount,
        "channel": channel,
        "payment_method": payment_method,
        "location": location,
        "device": device,
        "behavioral_raw": behavioral_raw,
        "is_fraud": is_fraud,
        "fraud_pattern": fraud_pattern,
    }


def rand_time(ws: datetime, we: datetime) -> datetime:
    span = (we - ws).total_seconds()
    return ws + timedelta(seconds=random.uniform(0, span))


def haversine_km(lat1, lon1, lat2, lon2) -> float:
    lat1_r, lon1_r, lat2_r, lon2_r = map(math.radians, (lat1, lon1, lat2, lon2))
    dlat = lat2_r - lat1_r
    dlon = lon2_r - lon1_r
    a = math.sin(dlat / 2) ** 2 + math.cos(lat1_r) * math.cos(lat2_r) * math.sin(dlon / 2) ** 2
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(a))


def offset_latlon(lat, lon, distance_km, bearing_deg) -> tuple[float, float]:
    lat_r = math.radians(lat)
    bearing_r = math.radians(bearing_deg)
    angular_dist = distance_km / EARTH_RADIUS_KM

    new_lat_r = math.asin(
        math.sin(lat_r) * math.cos(angular_dist) +
        math.cos(lat_r) * math.sin(angular_dist) * math.cos(bearing_r)
    )
    new_lon_r = math.radians(lon) + math.atan2(
        math.sin(bearing_r) * math.sin(angular_dist) * math.cos(lat_r),
        math.cos(angular_dist) - math.sin(lat_r) * math.sin(new_lat_r)
    )
    return math.degrees(new_lat_r), math.degrees(new_lon_r)


def make_high_amount_single_tx(source, target, ws, we, *, accounts=None) -> list:
    channel, payment_method = pick_channel_and_payment_method()
    return [build_fraud_tx(
        source, target, rand_time(ws, we),
        amount=random.randint(1_001_000_000, 2_000_000_000),
        channel=channel, payment_method=payment_method,
        location=make_location(source), device=make_device(source),
        behavioral_raw=make_behavioral_raw(),
        fraud_pattern=HIGH_AMOUNT_SINGLE,
    )]


# the account list is loaded once and never mutated, so the filtered result is cached per list
blacklisted_cache = {"accounts": None, "mules": []}


def get_blacklisted_accounts(accounts: list[dict]) -> list[dict]:
    if blacklisted_cache["accounts"] is not accounts:
        mules = [a for a in accounts if a["account_id"].startswith(BLACKLIST_ID_PREFIX)]
        if not mules:
            raise ValueError(f"no blacklisted accounts found (expected account_id prefix {BLACKLIST_ID_PREFIX!r})")
        blacklisted_cache["accounts"] = accounts
        blacklisted_cache["mules"] = mules
    return blacklisted_cache["mules"]


def make_blacklisted_target_tx(source, _, ws, we, *, accounts) -> list:
    mule_target = random.choice(get_blacklisted_accounts(accounts))

    channel, payment_method = pick_channel_and_payment_method()
    return [build_fraud_tx(
        source, mule_target, rand_time(ws, we),
        amount=make_transaction_amount(source),
        channel=channel, payment_method=payment_method,
        location=make_location(source), device=make_device(source),
        behavioral_raw=make_behavioral_raw(),
        fraud_pattern=BLACKLISTED_TARGET,
    )]


def make_impossible_travel_tx(source, target, ws, we, *, accounts=None) -> list:
    gap_s = random.uniform(60, 300)
    max_start = max(1.0, (we - ws).total_seconds() - gap_s)
    t1 = ws + timedelta(seconds=random.uniform(0, max_start))
    t2 = t1 + timedelta(seconds=gap_s)

    loc1 = make_location(source)

    min_distance_km = IMPOSSIBLE_SPEED_KMH * (gap_s / 3600) * 1.5  # margin above the threshold
    bearing = random.uniform(0, 360)
    lat2, lon2 = offset_latlon(source["home_lat"], source["home_lon"], min_distance_km, bearing)
    foreign_prefix = random.choice([p for p in IP_PREFIX_POOL if p != source["home_ip_prefix"]])
    loc2 = {
        "lat": round(lat2, 6),
        "lon": round(lon2, 6),
        "ip_address": f"{foreign_prefix}.{random.randint(1, 254)}",
    }

    channel, payment_method = pick_channel_and_payment_method()
    device = make_device(source)

    return [
        build_fraud_tx(
            source, target, t1,
            amount=make_transaction_amount(source),
            channel=channel, payment_method=payment_method,
            location=loc1, device=device, behavioral_raw=make_behavioral_raw(),
            fraud_pattern="NONE", is_fraud=False,
        ),
        build_fraud_tx(
            source, target, t2,
            amount=make_transaction_amount(source),
            channel=channel, payment_method=payment_method,
            location=loc2, device=device, behavioral_raw=make_behavioral_raw(),
            fraud_pattern=IMPOSSIBLE_TRAVEL,
        ),
    ]


def make_rapid_fanout_tx(source, target, ws, we, *, accounts, n: int = 5) -> list:
    pool = [a for a in accounts if a["account_id"] != source["account_id"]]
    targets = random.sample(pool, n)

    window_s = min(120, (we - ws).total_seconds())
    base = ws + timedelta(seconds=random.uniform(0, max(0, (we - ws).total_seconds() - window_s)))
    times = sorted(base + timedelta(seconds=random.uniform(0, window_s)) for _ in range(n))

    channel, payment_method = pick_channel_and_payment_method()
    device = make_device(source)
    
    return [
        build_fraud_tx(
            source, tgt, t,
            amount=random.randint(100_000_000, 300_000_000),
            channel=channel, payment_method=payment_method,
            location=make_location(source), device=device, behavioral_raw=make_behavioral_raw(),
            fraud_pattern=RAPID_FANOUT if i > 0 else "NONE", is_fraud=i > 0,
        )
        for i, (tgt, t) in enumerate(zip(targets, times))
    ]


def make_pin_brute_force_tx(source, target, ws, we, *, accounts=None, n: int = 4) -> list:
    window_s = min(60, (we - ws).total_seconds())
    base = ws + timedelta(seconds=random.uniform(0, max(0, (we - ws).total_seconds() - window_s)))
    times = sorted(base + timedelta(seconds=random.uniform(0, window_s)) for _ in range(n))

    channel, payment_method = pick_channel_and_payment_method()
    device = make_device(source)

    return [
        build_fraud_tx(
            source, target, t,
            amount=(random.randint(10, 50) * 1_000 if i == 0
                    else round(source["avg_amount"] * random.uniform(10, 20), -3)),
            channel=channel, payment_method=payment_method,
            location=make_location(source), device=device,
            behavioral_raw={
                "pin_retry_count": random.randint(3, 4) if i == 0 else 0,
                "session_duration_sec": round(random.uniform(10, 18) if i == 0 else random.uniform(1, 2), 1),
            },
            fraud_pattern=PIN_BRUTE_FORCE if i >= 2 else "NONE", is_fraud=i >= 2,
        )
        for i, t in enumerate(times)
    ]


INJECTOR_MAP = {
    HIGH_AMOUNT_SINGLE: make_high_amount_single_tx,
    BLACKLISTED_TARGET: make_blacklisted_target_tx,
    IMPOSSIBLE_TRAVEL:  make_impossible_travel_tx,
    RAPID_FANOUT:       make_rapid_fanout_tx,
    PIN_BRUTE_FORCE:    make_pin_brute_force_tx,
}
