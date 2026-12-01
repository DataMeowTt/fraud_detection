# Business time is the simulated clock (decision_transactions.event_time). The Iceberg tables keep every generator
# run; runs never share simulated time, so the current run is the data after the last gap in simulated time.
# Windows are measured back from its latest event. Everything here comes from the Iceberg metadata (lake_stats).
from datetime import datetime, timedelta, timezone

from fastapi import Query

from athena import ts
from lake_stats import FileStats, decisions

NICE_BUCKETS = [60, 300, 900, 1800, 3600, 7200, 10800, 21600, 43200, 86400, 172800, 604800]

# Between two runs the simulated clock jumps by at least half a day (see transaction-generator settings.py); inside a
# run, consecutive checkpoint files cover adjacent stretches of simulated time.
RUN_GAP = timedelta(hours=6)

DEFAULT_MINUTES = 7 * 24 * 60
# at most 7 simulated days (~7 real minutes of data at demo speed) and at most REAL_WINDOW of real time (a Benchmark 6h
# day is 6 real hours, ~35M rows): bigger windows scan too much in Athena
REAL_WINDOW = timedelta(minutes=30)
WINDOW = Query(DEFAULT_MINUTES, ge=1, le=DEFAULT_MINUTES,
               description="Simulated minutes back from the latest event")


def current_run(files: list[FileStats]) -> list[FileStats]:
    ordered = sorted(files, key=lambda f: f.event_min)
    start, reach = 0, ordered[0].event_max
    for i, f in enumerate(ordered[1:], 1):
        if f.event_min - reach > RUN_GAP:
            start = i
        reach = max(reach, f.event_max)
    return ordered[start:]


# Window of `minutes` simulated minutes ending at the latest event, with a chart bucket size that
# gives about `buckets` points, plus the produced_at range of the files it touches: filtering on it as well lets
# Athena read only those hour partitions.
def sim_window(minutes: int, buckets: int = 60) -> dict:
    files = decisions.files()
    if not files:
        epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
        return {"sim_from": epoch, "sim_to": epoch, "real_from": epoch, "real_to": epoch,
                "bucket": 60, "empty": True, "span": 0, "run_first": epoch}
    run = current_run(files)
    first, last = min(f.event_min for f in run), max(f.event_max for f in run)
    real_last = max(f.produced_max for f in run)
    recent = min(f.event_min for f in run if f.produced_max >= real_last - REAL_WINDOW)
    start = max(first, last - timedelta(minutes=minutes), recent)
    span = max((last - start).total_seconds(), 60)
    bucket = next((b for b in NICE_BUCKETS if b >= span / buckets), NICE_BUCKETS[-1])
    return {"sim_from": start, "sim_to": last, "bucket": bucket, "empty": False, "span": span, "run_first": first,
            **real_range(run, start, last)}


def real_range(files: list[FileStats], sim_from: datetime, sim_to: datetime) -> dict:
    touched = [f for f in files if f.event_max >= sim_from and f.event_min <= sim_to] or files
    return {"real_from": min(f.produced_min for f in touched), "real_to": max(f.produced_max for f in touched)}


def clock() -> dict:
    files = decisions.files()
    if not files:
        return {"transactions": 0, "sim_first": None, "sim_last": None, "run_started": None, "last_received": None}
    run = current_run(files)
    return {
        "transactions": sum(f.records for f in run),
        "sim_first": min(f.event_min for f in run),
        "sim_last": max(f.event_max for f in run),
        "run_started": min(f.produced_min for f in run),
        "last_received": max(f.produced_max for f in run),
    }


def in_window(w: dict, alias: str = "t", event_col: str = "event_time") -> str:
    """Rows of the window: simulated time, plus produced_at for partition pruning."""
    return (f"{alias}.{event_col} BETWEEN {ts(w['sim_from'])} AND {ts(w['sim_to'])} "
            f"AND {alias}.produced_at BETWEEN {ts(w['real_from'])} AND {ts(w['real_to'])}")


def raw_in_window(w: dict, alias: str = "g") -> str:
    return in_window(w, alias, "event_timestamp")
