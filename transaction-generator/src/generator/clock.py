import random
from dataclasses import dataclass
from datetime import datetime, timedelta

from src.settings import HOUR_LOAD, LOCAL_TZ, MAX_THROUGHPUT, MIN_THROUGHPUT, START_DATE, TICKS_PER_DAY

TICK_SPAN = timedelta(days=1) / TICKS_PER_DAY


# One tick = one real second of sending = a fixed slice of simulated time.
@dataclass
class Tick:
    start: datetime
    end: datetime

    @classmethod
    def at(cls, index: int) -> "Tick":
        start = START_DATE + index * TICK_SPAN
        return cls(start, start + TICK_SPAN)

    # local hour at the tick's midpoint; drives throughput, fraud ratio and fraud mix
    @property
    def hour(self) -> int:
        return (self.start + TICK_SPAN / 2).astimezone(LOCAL_TZ).hour

    def throughput(self) -> int:
        return round(MIN_THROUGHPUT + (MAX_THROUGHPUT - MIN_THROUGHPUT) * HOUR_LOAD[self.hour])

    def random_time(self) -> datetime:
        return self.start + random.random() * TICK_SPAN

    # start time for a fraud sequence lasting `duration_s`, so the whole sequence fits inside this tick
    def sequence_start(self, duration_s: float) -> datetime:
        room = max(0.0, TICK_SPAN.total_seconds() - duration_s)
        return self.start + timedelta(seconds=random.uniform(0, room))
