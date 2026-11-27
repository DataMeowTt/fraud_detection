import random
from collections import defaultdict

from src.settings import (
    ACCOUNT_AGE_BUCKETS, ACCOUNT_LOCATION_SPREAD_DEG, CITY_COORDS, FAMILIAR_ACCOUNTS_RANGE, FAMILIAR_BLOCK,
    IP_PREFIX_POOL, KYC_LEVEL_WEIGHTS, KYC_STATUS_WEIGHTS, MCC_TELECOM, MCC_UTILITIES,
    MERCHANT_MCC_WEIGHTS, NUM_ACCOUNTS, PERSONA_AVG_AMOUNT, PERSONA_WEIGHTS, SEED,
)


def pick(weights: dict):
    return random.choices(list(weights), weights=list(weights.values()))[0]


def pick_age_days() -> int:
    share, lo, hi = zip(*ACCOUNT_AGE_BUCKETS)
    bucket = random.choices(range(len(share)), weights=share)[0]
    return random.randint(lo[bucket], hi[bucket])


def account_id(i: int) -> str:
    return f"ACC_{i:05d}"  # at least 5 digits: ACC_00000 .. ACC_99999, then ACC_100000 .. ACC_2999999


def build_accounts(first: int, count: int) -> list[dict]:
    """Accounts first .. first+count-1. Familiar accounts come from the account's own FAMILIAR_BLOCK, so a run
    using the first k blocks never transfers to an account outside them."""
    accounts = []
    cities = list(CITY_COORDS.values())
    for i in range(first, first + count):
        persona = pick(PERSONA_WEIGHTS)
        avg_30d = round(random.uniform(*PERSONA_AVG_AMOUNT[persona]), -3)
        avg_7d = round(avg_30d * random.uniform(0.8, 1.25), -3)
        avg_24h = round(avg_7d * random.uniform(0.5, 1.6), -3)
        city_lat, city_lon = random.choice(cities)

        block = i - i % FAMILIAR_BLOCK
        block_size = min(FAMILIAR_BLOCK, NUM_ACCOUNTS - block)
        n_familiar = random.randint(*FAMILIAR_ACCOUNTS_RANGE)
        familiar = [account_id(block + j) for j in random.sample(range(block_size), n_familiar + 1)
                    if block + j != i][:n_familiar]

        accounts.append({
            "account_id":       account_id(i),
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


# Not stored in the pool: seeded by the account id, so a merchant keeps the same merchant_id/mcc every run.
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


def build_pool(chunk: int = 100_000):
    """All NUM_ACCOUNTS accounts in id order, a chunk of dicts at a time (3M dicts at once would take several GB)."""
    random.seed(SEED)
    for first in range(0, NUM_ACCOUNTS, chunk):
        yield build_accounts(first, min(chunk, NUM_ACCOUNTS - first))


# AWS_PROFILE=fraud-detection python -m src.generator.pool             (writes seed/ and overwrites fraud.accounts)
# AWS_PROFILE=fraud-detection python -m src.generator.pool --local F   (writes only the parquet file F: no AWS)
if __name__ == "__main__":
    import argparse

    from src.infra.lake import accounts_table, write_accounts

    parser = argparse.ArgumentParser()
    parser.add_argument("--local", help="write the seed to this local parquet file instead of S3 + Iceberg")
    args = parser.parse_args()

    table = accounts_table(build_pool())
    if args.local:
        import pyarrow.parquet as pq

        pq.write_table(table, args.local, compression="zstd")
        print(f"[pool] wrote {args.local}")
    else:
        write_accounts(table)
    print(f"[pool] seeded {table.num_rows:,} accounts")
