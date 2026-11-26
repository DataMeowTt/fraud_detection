import random
from collections import defaultdict

from src.settings import (
    ACCOUNT_AGE_BUCKETS, ACCOUNT_LOCATION_SPREAD_DEG, CITY_COORDS, FAMILIAR_ACCOUNTS_RANGE,
    IP_PREFIX_POOL, KYC_LEVEL_WEIGHTS, KYC_STATUS_WEIGHTS, MCC_TELECOM, MCC_UTILITIES,
    MERCHANT_MCC_WEIGHTS, NUM_ACCOUNTS, PERSONA_AVG_AMOUNT, PERSONA_WEIGHTS, SEED,
)


def pick(weights: dict):
    return random.choices(list(weights), weights=list(weights.values()))[0]


def pick_age_days() -> int:
    share, lo, hi = zip(*ACCOUNT_AGE_BUCKETS)
    bucket = random.choices(range(len(share)), weights=share)[0]
    return random.randint(lo[bucket], hi[bucket])


def build_accounts() -> list[dict]:
    ids = [f"ACC_{i:05d}" for i in range(NUM_ACCOUNTS)]
    accounts = []
    for i, account_id in enumerate(ids):
        persona = pick(PERSONA_WEIGHTS)
        avg_30d = round(random.uniform(*PERSONA_AVG_AMOUNT[persona]), -3)
        avg_7d = round(avg_30d * random.uniform(0.8, 1.25), -3)
        avg_24h = round(avg_7d * random.uniform(0.5, 1.6), -3)
        city_lat, city_lon = random.choice(list(CITY_COORDS.values()))

        n_familiar = random.randint(*FAMILIAR_ACCOUNTS_RANGE)
        familiar = [ids[j] for j in random.sample(range(NUM_ACCOUNTS), n_familiar + 1) if j != i][:n_familiar]

        accounts.append({
            "account_id":       account_id,
            "avg_amount_24h":   int(avg_24h),
            "avg_amount_7d":    int(avg_7d),
            "avg_amount_30d":   int(avg_30d),
            "home_lat":         round(city_lat + random.uniform(-ACCOUNT_LOCATION_SPREAD_DEG, ACCOUNT_LOCATION_SPREAD_DEG), 6),
            "home_lon":         round(city_lon + random.uniform(-ACCOUNT_LOCATION_SPREAD_DEG, ACCOUNT_LOCATION_SPREAD_DEG), 6),
            "home_ip_prefix":   random.choice(IP_PREFIX_POOL),
            "account_age":      pick_age_days(),
            "persona":          persona,
            "kyc_level":        pick(KYC_LEVEL_WEIGHTS),
            "kyc_status":       pick(KYC_STATUS_WEIGHTS),
            "familiar_account": familiar,
        })
    return accounts


# Not stored in ClickHouse: seeded by the account id, so a merchant keeps the same merchant_id/mcc every run.
def merchant_profile(account_id: str) -> tuple[str, str]:
    rng = random.Random(account_id)
    mcc = rng.choices(list(MERCHANT_MCC_WEIGHTS), weights=list(MERCHANT_MCC_WEIGHTS.values()))[0]
    return account_id.replace("ACC_", "MER_"), mcc


class Pool:
    def __init__(self, accounts: list[dict]):
        self.accounts = accounts
        self.by_id = {a["account_id"]: a for a in accounts}
        self.by_persona = defaultdict(list)
        for a in accounts:
            self.by_persona[a["persona"]].append(a)
        self.merchants_by_mcc = defaultdict(list)
        for a in accounts:
            if a["persona"] == "MERCHANT":
                a["merchant_id"], a["mcc"] = merchant_profile(a["account_id"])
                self.merchants_by_mcc[a["mcc"]].append(a)
        self.shop_merchants = [m for mcc, ms in self.merchants_by_mcc.items()
                               if mcc not in (MCC_UTILITIES, MCC_TELECOM) for m in ms]

    def random_account(self, exclude: str | None = None) -> dict:
        while True:
            account = random.choice(self.accounts)
            if account["account_id"] != exclude:
                return account


if __name__ == "__main__":
    from src.infra.clickhouse import get_client, insert_accounts

    random.seed(SEED)
    accounts = build_accounts()
    client = get_client()
    try:
        insert_accounts(client, accounts)
    finally:
        client.close()
    print(f"[pool] seeded {len(accounts):,} accounts → fraud_detection.accounts")
