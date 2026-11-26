import heapq
import itertools
import random
from datetime import timedelta

from src.generator.clock import Tick
from src.generator.fraud import SCENARIOS, pick_victim, random_scenario
from src.generator.noise import Noise
from src.generator.normal import make_normal_tx
from src.generator.pool import Pool
from src.generator.transaction import format_timestamp
from src.settings import FRAUD_RATIO_BY_HOUR, FRAUD_SCALE, TICKS_PER_DAY

# fraud skips victims with a trip this close (an ML pattern lasts up to ~7h)
FRAUD_AWAY_MARGIN = timedelta(hours=12)


# Yields one tick of transactions: N normal (from the hourly throughput curve, or tps_ref[0] when a fixed
# TPS is set) plus ~FRAUD_RATIO_BY_HOUR[hour] * N fraud on top, sorted by event time.
# Warmup ticks have negative indexes: simulated time just before START_DATE, normal traffic only, so the
# per-account state they leave in CEP is plain customer behaviour.
# Normal traffic carries some noise (business trips, 3 wrong PINs, big purchases: see noise.py).
# Fraud txs that happen after the current tick (multi-tx ML patterns last minutes to hours) wait in `later`
# and go out with the tick they fall in, so every tx is sent in event-time order.
# Labels on every tx (not sent to Kafka): is_fraud, fraud_pattern, fraud_event_id (-1 = not fraud), noise.
def generate(tps_ref: list, pool: Pool, first_tick: int = 0):
    fraud_due = 0.0  # carries fractions over ticks, so the ratio holds even when N * ratio < 1
    later = []       # heap of (event_timestamp, seq, tx)
    seq = itertools.count()
    event_ids = itertools.count()
    noise = Noise()
    planned_day = None
    index = first_tick
    while True:
        tick = Tick.at(index)
        day = index // TICKS_PER_DAY
        if day != planned_day:
            noise.plan_day(Tick.at(day * TICKS_PER_DAY).start, pool.accounts)
            planned_day = day
        tick_end = format_timestamp(tick.end)

        n_normal = tps_ref[0] or tick.throughput()
        batch = [normal_tx(pool, noise, tick) for _ in range(n_normal)]

        while later and later[0][0] < tick_end:
            batch.append(heapq.heappop(later)[2])

        if index >= 0:
            fraud_due += n_normal * FRAUD_RATIO_BY_HOUR[tick.hour] * FRAUD_SCALE
        while fraud_due >= 1:
            scenario = random_scenario(tick.hour)
            victim = pick_victim(scenario, pool)
            while noise.away(victim["account_id"], tick.start - FRAUD_AWAY_MARGIN, tick.end + FRAUD_AWAY_MARGIN):
                victim = pick_victim(scenario, pool)
            scenario_txs = SCENARIOS[scenario](victim, pool, tick)
            event_id = next(event_ids)
            for tx in scenario_txs:
                tx["fraud_event_id"] = event_id if tx["is_fraud"] else -1
                tx["noise"] = "NONE"
                if tx["event_timestamp"] < tick_end:
                    batch.append(tx)
                else:
                    heapq.heappush(later, (tx["event_timestamp"], next(seq), tx))
            fraud_due -= sum(tx["is_fraud"] for tx in scenario_txs)

        # event-time order, so per-account sequences (CEP) arrive in the order they happened
        batch.sort(key=lambda tx: tx["event_timestamp"])
        yield batch
        index += 1


# accounts on the way to / back from a trip make no transaction: pick another one
def normal_tx(pool: Pool, noise: Noise, tick: Tick) -> dict:
    while True:
        account, at = random.choice(pool.accounts), tick.random_time()
        if not noise.in_transit(account["account_id"], at):
            break
    tx = noise.apply(make_normal_tx(account, pool, at), account, at)
    tx["fraud_event_id"] = -1
    return tx
