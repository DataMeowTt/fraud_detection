from fastapi import APIRouter

from athena import query
from cache import ttl_cache
from sql import AMOUNT, DECISIONS, DETECTOR, FLAGGED, RAW, bucket, fill_buckets
from sim_window import WINDOW, in_window, raw_in_window, sim_window

router = APIRouter()


@router.get("/api/rules")
@ttl_cache
def rules(minutes: int = WINDOW):
    w = sim_window(minutes, buckets=30)
    detectors = query(f"""
        SELECT
            {DETECTOR}                                   AS detector,
            count(*)                                     AS hits,
            count_if(t.decision = 'BLOCK')               AS blocks,
            count_if(t.decision = 'ALERT')               AS alerts,
            count_if(g.is_fraud)                         AS true_fraud,
            count_if(NOT g.is_fraud)                     AS false_positives,
            sum({AMOUNT})                                AS amount,
            coalesce(sum({AMOUNT}) FILTER (WHERE NOT g.is_fraud), 0) AS false_positive_amount,
            max(t.event_time)                            AS last_hit
        FROM {DECISIONS} t
        INNER JOIN {RAW} g ON g.tx_id = t.tx_id
        WHERE {in_window(w)} AND {raw_in_window(w)} AND {FLAGGED}
        GROUP BY 1 ORDER BY hits DESC
    """)

    trend_rows = [] if w["empty"] else query(f"""
        SELECT
            {DETECTOR} AS detector,
            {bucket(w['bucket'])} AS time,
            count(*) AS hits
        FROM {DECISIONS} t
        WHERE {in_window(w)} AND {FLAGGED}
        GROUP BY 1, 2
        ORDER BY 1, 2
    """)
    by_detector: dict[str, list] = {}
    for row in trend_rows:
        by_detector.setdefault(row["detector"], []).append({"time": row["time"], "hits": row["hits"]})

    for d in detectors:
        d["precision"] = round(100 * d["true_fraud"] / d["hits"], 1) if d["hits"] else None
        d["trend"] = fill_buckets(by_detector.get(d["detector"], []), w, {"hits": 0})
    return {"detectors": detectors, "bucket_seconds": w["bucket"]}
