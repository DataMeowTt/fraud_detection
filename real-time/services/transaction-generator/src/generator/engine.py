import random
from datetime import datetime, timedelta

from src.config.settings import FRAUD_RATIO
from src.generator.fraud_tx import INJECTOR_MAP
from src.generator.tx_builder import make_transaction

CYCLE_SECONDS = 24 * 3600


def make_fraud_txs(budget: int, ws: datetime, we: datetime, accounts: list[dict]) -> list[dict]:
    txs = []
    n_fraud = 0
    while n_fraud < budget:
        source, target = random.sample(accounts, 2)
        scenario = random.choice(list(INJECTOR_MAP.values()))
        scenario_txs = scenario(source, target, ws, we, accounts=accounts)
        txs.extend(scenario_txs)
        n_fraud += sum(tx["is_fraud"] for tx in scenario_txs)
    return txs


def generate(tps_ref: list, start_date: datetime, windows: list, accounts: list[dict]):
    sec = 0
    while True:
        cycle = sec // len(windows)
        idx   = sec % len(windows)
        offset_s, duration_s = windows[idx]

        window_start = start_date + timedelta(seconds=cycle * CYCLE_SECONDS + offset_s)
        window_end   = window_start + timedelta(seconds=duration_s)

        batch = []
        for _ in range(tps_ref[0]):
            source, target = random.sample(accounts, 2)
            event_dt = window_start + timedelta(seconds=random.uniform(0, duration_s))
            batch.append(make_transaction(source, target, event_dt))

        batch.extend(make_fraud_txs(round(tps_ref[0] * FRAUD_RATIO), window_start, window_end, accounts))
        # sent in event-time order so per-account sequences (CEP, ML history) arrive in the order they happened
        batch.sort(key=lambda tx: tx["simulation_timestamp"])
        yield batch

        sec += 1
