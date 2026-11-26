from fastapi import APIRouter

from clickhouse import CLICKHOUSE_URL, query

router = APIRouter()


@router.get("/api/health")
def health():
    query("SELECT 1 AS ok")
    return {"status": "ONLINE", "clickhouse": CLICKHOUSE_URL}


@router.get("/api/clock")
def clock():
    return query("""
        SELECT
            count()                     AS transactions,
            min(event_time)             AS sim_first,
            max(event_time)             AS sim_last,
            min(produced_at)            AS run_started,
            max(produced_at)            AS last_received
        FROM decision_transactions
    """)[0]
