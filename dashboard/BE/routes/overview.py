from datetime import datetime, timedelta

from fastapi import APIRouter

from clickhouse import query
from sql import BUCKET, FILL_BUCKETS, FLAGGED, IN_WINDOW
from sim_window import WINDOW, fmt, params, sim_window

router = APIRouter()


@router.get("/api/overview")
def overview(minutes: int = WINDOW):
    w = sim_window(minutes)
    totals = """
            count()                                              AS total,
            sum(toFloat64(t.amount))                             AS total_amount,
            countIf(t.decision = 'BLOCK')                        AS blocked,
            sumIf(toFloat64(t.amount), t.decision = 'BLOCK')     AS blocked_amount,
            countIf(t.decision = 'ALERT')                        AS alerts,
            sumIf(toFloat64(t.amount), t.decision = 'ALERT')     AS alert_amount,
            countIf(t.decision = 'APPROVED')                     AS approved
    """
    current = query(f"SELECT {totals} FROM decision_transactions t WHERE {IN_WINDOW}", **params(w))[0]

    # the same length of simulated time just before the window, only when the run covers all of it
    previous = None
    if minutes and not w["empty"]:
        start, end = datetime.fromisoformat(w["sim_from"]), datetime.fromisoformat(w["sim_to"])
        prev_start = start - (end - start)
        if prev_start >= datetime.fromisoformat(w["run_first"]):
            prev = {"sim_from": fmt(prev_start), "sim_to": fmt(start - timedelta(milliseconds=1)), "bucket": w["bucket"]}
            previous = query(f"SELECT {totals} FROM decision_transactions t WHERE {IN_WINDOW}", **prev)[0]

    quality = query(f"""
        SELECT
            countIf(g.is_fraud)                                              AS fraud_total,
            countIf(g.is_fraud AND {FLAGGED})                                AS fraud_caught,
            sumIf(toFloat64(g.amount), g.is_fraud AND t.decision = 'APPROVED') AS fraud_missed_amount,
            countIf(NOT g.is_fraud)                                          AS legit_total,
            countIf(NOT g.is_fraud AND {FLAGGED})                            AS false_positives
        FROM decision_transactions t
        INNER JOIN raw_transactions g ON g.tx_id = t.tx_id
        WHERE {IN_WINDOW}
    """, **params(w))[0]

    unscored = query("""
        SELECT
            count()                                                       AS failed,
            countIf(tx_id IN (SELECT tx_id FROM decision_transactions))            AS recovered
        FROM dlq_records
        WHERE dlq_topic = 'transactions-dlq' AND attempt = 0
          AND ({minutes:UInt32} = 0 OR parseDateTime64BestEffortOrNull(JSONExtractString(raw_payload, 'event_timestamp'), 3)
              BETWEEN {sim_from:DateTime64(3)} AND {sim_to:DateTime64(3)})
    """, minutes=minutes, **params(w))[0]

    trend = [] if w["empty"] else query(f"""
        SELECT
            {BUCKET} AS time,
            countIf(t.decision = 'APPROVED') AS approved,
            countIf(t.decision = 'ALERT')    AS alert,
            countIf(t.decision = 'BLOCK')    AS block,
            sumIf(toFloat64(t.amount), t.decision = 'BLOCK') AS blocked_amount
        FROM decision_transactions t
        WHERE {IN_WINDOW}
        GROUP BY time
        ORDER BY time {FILL_BUCKETS}
    """, **params(w))

    return {
        "current": current,
        "previous": previous,
        "quality": quality,
        "unscored": {**unscored, "unscored": unscored["failed"] - unscored["recovered"]},
        "trend": trend,
        "bucket_seconds": w["bucket"],
        "sim_from": w["sim_from"],
        "sim_to": w["sim_to"],
    }
