# SQL fragments and helpers shared by the routes. `t` = decision_transactions, `g` = raw_transactions (ground truth).
from datetime import datetime, timedelta, timezone

from athena import DB, TIME_FORMAT

DECISIONS = f"{DB}.decision_transactions"
RAW = f"{DB}.raw_transactions"
ACCOUNTS = f"{DB}.accounts"
DLQ = f"{DB}.dlq_records"

# Which detector produced a decision: CEP pattern, rule, or none
DETECTOR = """CASE
    WHEN t.cep_pattern IS NOT NULL THEN concat('CEP · ', t.cep_pattern)
    WHEN t.rule_hit IS NOT NULL THEN concat('RULE · ', t.rule_hit)
    ELSE 'NONE' END"""

FLAGGED = "t.decision != 'APPROVED'"
AMOUNT = "CAST(t.amount AS double)"
# broker append -> decision: both stamped on the stack-node (produced_at is the laptop's clock)
LATENCY_MS = "date_diff('millisecond', coalesce(t.kafka_at, t.produced_at), t.decided_at)"


def bucket(seconds: int, column: str = "t.event_time") -> str:
    return f"from_unixtime(floor(to_unixtime({column}) / {seconds}) * {seconds})"


# Zero-fills empty buckets so charts span the whole window instead of only the buckets that had data
# (ClickHouse did this with WITH FILL). rows: {"time": "<TIME_FORMAT>", **values}, one per bucket that had data.
def fill_buckets(rows: list[dict], w: dict, zero: dict) -> list[dict]:
    step = w["bucket"]
    by_time = {row["time"]: row for row in rows}

    def floor(dt: datetime) -> int:
        return int(dt.timestamp()) // step * step

    out = []
    for t in range(floor(w["sim_from"]), floor(w["sim_to"]) + step, step):
        key = datetime.fromtimestamp(t, timezone.utc).strftime(TIME_FORMAT)
        out.append(by_time.get(key) or {"time": key, **zero})
    return out


def hour_of(value: str) -> tuple[datetime, datetime]:
    """The produced_at hour partition holding `value` (a timestamp as returned by the API)."""
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    dt = dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    start = dt.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)
    return start, start + timedelta(hours=1) - timedelta(microseconds=1)
