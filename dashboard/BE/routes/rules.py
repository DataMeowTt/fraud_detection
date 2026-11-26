from fastapi import APIRouter

from clickhouse import query
from sql import BUCKET, DETECTOR, FILL_BUCKETS, FLAGGED, IN_WINDOW
from sim_window import WINDOW, params, sim_window

router = APIRouter()


@router.get("/api/rules")
def rules(minutes: int = WINDOW):
    w = sim_window(minutes, buckets=30)
    detectors = query(f"""
        SELECT
            {DETECTOR}                                   AS detector,
            count()                                      AS hits,
            countIf(t.decision = 'BLOCK')                AS blocks,
            countIf(t.decision = 'ALERT')                AS alerts,
            countIf(g.is_fraud)                          AS true_fraud,
            countIf(NOT g.is_fraud)                      AS false_positives,
            sum(toFloat64(t.amount))                     AS amount,
            sumIf(toFloat64(t.amount), NOT g.is_fraud)   AS false_positive_amount,
            max(t.event_time)                            AS last_hit
        FROM decision_transactions t
        INNER JOIN raw_transactions g ON g.tx_id = t.tx_id
        WHERE {IN_WINDOW} AND {FLAGGED}
        GROUP BY detector ORDER BY hits DESC
    """, **params(w))

    trend_rows = [] if w["empty"] else query(f"""
        SELECT
            {DETECTOR} AS detector,
            {BUCKET} AS time,
            count() AS hits
        FROM decision_transactions t
        WHERE {IN_WINDOW} AND {FLAGGED}
        GROUP BY detector, time
        ORDER BY detector, time {FILL_BUCKETS}
    """, **params(w))
    trends: dict[str, list] = {}
    for row in trend_rows:
        trends.setdefault(row["detector"], []).append({"time": row["time"], "hits": row["hits"]})

    for d in detectors:
        d["precision"] = round(100 * d["true_fraud"] / d["hits"], 1) if d["hits"] else None
        d["trend"] = trends.get(d["detector"], [])
    return {"detectors": detectors, "bucket_seconds": w["bucket"]}
