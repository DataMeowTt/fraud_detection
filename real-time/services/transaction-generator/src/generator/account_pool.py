import random
import uuid
from datetime import datetime, time, timedelta, timezone

from src.config.settings import (
    ACCOUNT_AGE_BUCKETS, ACCOUNT_LOCATION_SPREAD_DEG, BASIC_DAILY_LIMIT,
    BLACKLIST_ID_PREFIX, BLACKLIST_REASONS, BLACKLIST_SOURCE_WEIGHTS, CITY_COORDS, DEVICE_OS_POOL,
    IP_PREFIX_POOL, IS_ROOTED_PROB, KYC_BASIC_PROB_RETAIL, KYC_STATUS_WEIGHTS,
    MONTHLY_LIMIT_MULTIPLIER, MULE_AGE_DAYS, MULE_BLACKLISTED_PROB,
    MULE_KYC_BASIC_PROB, NUM_ACCOUNTS, NUM_MULES, SEGMENT_PROFILES,
    SEGMENT_WEIGHTS, START_DATE,
)


def pick_weighted(weights: dict) -> str:
    return random.choices(list(weights.keys()), weights=list(weights.values()))[0]


def pick_age_days() -> int:
    buckets = [(lo, hi) for _, lo, hi in ACCOUNT_AGE_BUCKETS]
    ratios = [ratio for ratio, _, _ in ACCOUNT_AGE_BUCKETS]
    lo, hi = random.choices(buckets, weights=ratios)[0]
    return random.randint(lo, hi)


def build_account_pool() -> list[dict]:
    cities = list(CITY_COORDS.keys())
    mule_indices = set(random.sample(range(NUM_ACCOUNTS), NUM_MULES))

    accounts = []
    for i in range(NUM_ACCOUNTS):
        is_mule = i in mule_indices
        is_blacklisted = is_mule and random.random() < MULE_BLACKLISTED_PROB
        segment = "RETAIL" if is_mule else pick_weighted(SEGMENT_WEIGHTS)
        amount_range, limit_range, occupations = SEGMENT_PROFILES[segment]

        if is_mule:
            age_days = random.randint(*MULE_AGE_DAYS)
            is_basic = random.random() < MULE_KYC_BASIC_PROB
            kyc_status = "VERIFIED"
        else:
            age_days = pick_age_days()
            is_basic = segment == "RETAIL" and random.random() < KYC_BASIC_PROB_RETAIL
            kyc_status = pick_weighted(KYC_STATUS_WEIGHTS)

        daily_limit = BASIC_DAILY_LIMIT if is_basic else int(round(random.uniform(*limit_range), -6))

        city_lat, city_lon = CITY_COORDS[random.choice(cities)]
        os_version = random.choice(DEVICE_OS_POOL)
        device_prefix = "ios" if os_version.startswith("iOS") else "android"

        accounts.append({
            "account_id":        f"{BLACKLIST_ID_PREFIX if is_blacklisted else ''}ACC_{i:05d}",
            "avg_amount":        int(random.uniform(*amount_range)),
            "home_lat":          round(city_lat + random.uniform(-ACCOUNT_LOCATION_SPREAD_DEG, ACCOUNT_LOCATION_SPREAD_DEG), 6),
            "home_lon":          round(city_lon + random.uniform(-ACCOUNT_LOCATION_SPREAD_DEG, ACCOUNT_LOCATION_SPREAD_DEG), 6),
            "home_ip_prefix":    random.choice(IP_PREFIX_POOL),
            "device_id":         f"dev_{device_prefix}_{uuid.uuid4().hex[:8]}",
            "device_os_version": os_version,
            "device_is_rooted":  random.random() < IS_ROOTED_PROB,
            "opened_at":         (START_DATE - timedelta(days=age_days)).date(),
            "occupation":        random.choice(occupations),
            "segment":           segment,
            "kyc_level":         "BASIC" if is_basic else "BIOMETRIC_VERIFIED",
            "kyc_status":        kyc_status,
            "daily_limit":       daily_limit,
            "monthly_limit":     daily_limit * MONTHLY_LIMIT_MULTIPLIER,
            "is_mule":           is_mule,
        })

    return accounts


def build_blacklist(accounts: list[dict]) -> list[dict]:
    entries = []
    for acc in accounts:
        if not acc["account_id"].startswith(BLACKLIST_ID_PREFIX):
            continue
        opened_dt = datetime.combine(acc["opened_at"], time(), tzinfo=timezone.utc)
        listed_at = opened_dt + timedelta(seconds=random.uniform(0, (START_DATE - opened_dt).total_seconds()))
        entries.append({
            "account_id": acc["account_id"],
            "source":     pick_weighted(BLACKLIST_SOURCE_WEIGHTS),
            "reason":     random.choice(BLACKLIST_REASONS),
            "listed_at":  listed_at.replace(microsecond=0),
        })
    return entries


if __name__ == "__main__":
    # imported here so services/ml-training can reuse build_account_pool() without clickhouse-connect
    from src.utils.clickhouse import get_client, insert_accounts, insert_blacklist

    random.seed(42)
    accounts = build_account_pool()
    blacklist = build_blacklist(accounts)

    client = get_client()
    try:
        insert_accounts(client, accounts)
        insert_blacklist(client, blacklist)
    finally:
        client.close()

    print(f"[AccountPool] Seeded {len(accounts):,} accounts → fraud_detection.accounts")
    print(f"[AccountPool] Seeded {len(blacklist):,} entries → fraud_detection.account_blacklist")
