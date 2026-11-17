import random
from datetime import datetime, timedelta

from src.config.settings import FRAUD_RATIO
from src.generator.fraud_tx import INJECTOR_MAP, get_blacklisted_accounts
from src.generator.tx_builder import make_transaction

CYCLE_SECONDS = 24 * 3600


def clean_accounts(accounts: list[dict]) -> list[dict]:
    # blacklisted accounts only ever receive money through the BLACKLISTED_TARGET scenario;
    # anywhere else a transfer to them would be blocked by the BLACKLIST rule while labelled legit
    blacklisted = {a["account_id"] for a in get_blacklisted_accounts(accounts)}
    return [a for a in accounts if a["account_id"] not in blacklisted]


def make_fraud_txs(budget: int, ws: datetime, we: datetime, accounts: list[dict], clean: list[dict]) -> list[dict]:
    txs = []
    n_fraud = 0
    while n_fraud < budget:
        source, target = random.sample(clean, 2)
        scenario = random.choice(list(INJECTOR_MAP.values()))
        scenario_txs = scenario(source, target, ws, we, accounts=accounts)
        txs.extend(scenario_txs)
        n_fraud += sum(tx["is_fraud"] for tx in scenario_txs)
    return txs


def generate(tps_ref: list, start_date: datetime, windows: list, accounts: list[dict]):
    clean = clean_accounts(accounts)
    # fraud tx owed so far: carries the fraction (and any scenario overshoot) to later windows,
    # so the long-run ratio is FRAUD_RATIO even when TPS * FRAUD_RATIO < 1
    fraud_due = 0.0
    sec = 0
    while True:
        cycle = sec // len(windows)
        idx   = sec % len(windows)
        offset_s, duration_s = windows[idx]

        window_start = start_date + timedelta(seconds=cycle * CYCLE_SECONDS + offset_s)
        window_end   = window_start + timedelta(seconds=duration_s)

        batch = []
        for _ in range(tps_ref[0]):
            source, target = random.sample(clean, 2)
            event_dt = window_start + timedelta(seconds=random.uniform(0, duration_s))
            batch.append(make_transaction(source, target, event_dt))

        fraud_due += tps_ref[0] * FRAUD_RATIO
        fraud_txs = make_fraud_txs(int(fraud_due), window_start, window_end, accounts, clean)
        fraud_due -= sum(tx["is_fraud"] for tx in fraud_txs)
        batch.extend(fraud_txs)
        # sent in event-time order so per-account sequences (CEP, ML history) arrive in the order they happened
        batch.sort(key=lambda tx: tx["simulation_timestamp"])
        yield batch

        sec += 1
