import math
import random
from dataclasses import dataclass
from datetime import datetime, timedelta

from src.settings import HOUR_LOAD, LOAD_SEED, LOCAL_TZ, MAX_THROUGHPUT, MIN_THROUGHPUT, START_DATE, TICKS_PER_DAY

TICK_SPAN = timedelta(days=1) / TICKS_PER_DAY

# draws the per-tick Poisson noise; its own seeded generator, so it never shifts the other random draws
load_rng = random.Random(LOAD_SEED)


def poisson(lam: float, rng: random.Random) -> int:
    """A Poisson(lam) draw: Knuth's method for small lam, the normal approximation above (exact enough from ~30)."""
    if lam <= 0:
        return 0
    if lam < 30:
        limit, k, p = math.exp(-lam), 0, rng.random()
        while p > limit:
            k += 1
            p *= rng.random()
        return k
    return max(0, round(rng.gauss(lam, math.sqrt(lam))))


def load_at(local: datetime) -> float:
    """HOUR_LOAD at a local time, blended linearly from this hour's value to the next one's, so the load has no
    step at the hour boundaries (a simulated hour lasts 15 real minutes in the 6h benchmark)."""
    h = local.hour
    frac = (local.minute * 60 + local.second + local.microsecond / 1e6) / 3600
    return HOUR_LOAD[h] * (1 - frac) + HOUR_LOAD[(h + 1) % 24] * frac


# One tick = one real second of sending = a fixed slice of simulated time (24 simulated minutes at demo speed,
# 4 simulated seconds in the 6h benchmark: see TICKS_PER_DAY).
@dataclass
class Tick:
    start: datetime
    end: datetime

    @classmethod
    def at(cls, index: int) -> "Tick":
        start = START_DATE + index * TICK_SPAN
        return cls(start, start + TICK_SPAN)

    @property
    def midpoint(self) -> datetime:
        return (self.start + TICK_SPAN / 2).astimezone(LOCAL_TZ)

    # local hour at the tick's midpoint; drives the fraud ratio and fraud mix
    @property
    def hour(self) -> int:
        return self.midpoint.hour

    def expected_throughput(self) -> float:
        """Normal tx per tick on the (interpolated) load curve."""
        return MIN_THROUGHPUT + (MAX_THROUGHPUT - MIN_THROUGHPUT) * load_at(self.midpoint)

    def throughput(self) -> int:
        """Normal tx for this tick: Poisson noise around the curve, like independent customers."""
        return poisson(self.expected_throughput(), load_rng)

    def random_time(self) -> datetime:
        return self.start + random.random() * TICK_SPAN

    # start time for a fraud sequence lasting `duration_s`, so the whole sequence fits inside this tick (when the tick
    # is shorter, it starts at the tick start and its later txs wait for the tick they fall in: see engine.generate)
    def sequence_start(self, duration_s: float) -> datetime:
        room = max(0.0, TICK_SPAN.total_seconds() - duration_s)
        return self.start + timedelta(seconds=random.uniform(0, room))
