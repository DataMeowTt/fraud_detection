# Business time is the simulated clock (decision_transactions.event_time). Every generator run starts from an
# empty pipeline, so ClickHouse holds exactly one run; windows are measured back from its latest event.
from datetime import datetime, timedelta

from fastapi import Query

from clickhouse import query

NICE_BUCKETS = [60, 300, 900, 1800, 3600, 7200, 10800, 21600, 43200, 86400, 172800, 604800]

WINDOW = Query(0, ge=0, le=525600, description="Simulated minutes back from the latest event; 0 = whole run")


def fmt(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


# Query params for a window of `minutes` simulated minutes ending at the latest event (0 = whole run),
# with a chart bucket size that gives about `buckets` points.
def sim_window(minutes: int, buckets: int = 60) -> dict:
    run = query("SELECT toString(min(event_time)) AS first, toString(max(event_time)) AS last, count() AS n FROM decision_transactions")[0]
    if not run["n"]:
        epoch = "1970-01-01 00:00:00.000"
        return {"sim_from": epoch, "sim_to": epoch, "bucket": 60, "empty": True, "span": 0}
    first, last = datetime.fromisoformat(run["first"]), datetime.fromisoformat(run["last"])
    start = max(first, last - timedelta(minutes=minutes)) if minutes else first
    span = max((last - start).total_seconds(), 60)
    bucket = next((b for b in NICE_BUCKETS if b >= span / buckets), NICE_BUCKETS[-1])
    return {"sim_from": fmt(start), "sim_to": fmt(last), "bucket": bucket, "empty": False, "span": span,
            "run_first": fmt(first)}


def params(w: dict) -> dict:
    return {"sim_from": w["sim_from"], "sim_to": w["sim_to"], "bucket": w["bucket"]}
