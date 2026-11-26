from datetime import timedelta

from fastapi import APIRouter

from athena import jsonable, query, ts
from cache import ttl_cache
from lake_stats import decisions
from sql import AMOUNT, DECISIONS, DLQ, FLAGGED, RAW, bucket, fill_buckets
from sim_window import WINDOW, current_run, in_window, raw_in_window, real_range, sim_window

router = APIRouter()

# a DLQ record is written within seconds of its produced_at; the margin also covers dlq-tool replays
DLQ_MARGIN = timedelta(minutes=10)


@router.get("/api/overview")
@ttl_cache
def overview(minutes: int = WINDOW):
    w = sim_window(minutes)
    totals = f"""
            count(*)                                                   AS total,
            coalesce(sum({AMOUNT}), 0)                                 AS total_amount,
            count_if(t.decision = 'BLOCK')                             AS blocked,
            coalesce(sum({AMOUNT}) FILTER (WHERE t.decision = 'BLOCK'), 0) AS blocked_amount,
            count_if(t.decision = 'ALERT')                             AS alerts,
            coalesce(sum({AMOUNT}) FILTER (WHERE t.decision = 'ALERT'), 0) AS alert_amount,
            count_if(t.decision = 'APPROVED')                          AS approved
    """
    current = query(f"SELECT {totals} FROM {DECISIONS} t WHERE {in_window(w)}")[0]

    # the same length of simulated time just before the window, only when the run covers all of it
    previous = None
    if minutes and not w["empty"]:
        start, end = w["sim_from"], w["sim_to"]
        prev_start = start - (end - start)
        if prev_start >= w["run_first"]:
            prev_end = start - timedelta(milliseconds=1)
            prev = {"sim_from": prev_start, "sim_to": prev_end,
                    **real_range(current_run(decisions.files()), prev_start, prev_end)}
            previous = query(f"SELECT {totals} FROM {DECISIONS} t WHERE {in_window(prev)}")[0]

    quality = query(f"""
        SELECT
            count_if(g.is_fraud)                                               AS fraud_total,
            count_if(g.is_fraud AND {FLAGGED})                                 AS fraud_caught,
            coalesce(sum(CAST(g.amount AS double)) FILTER (WHERE g.is_fraud AND t.decision = 'APPROVED'), 0)
                                                                               AS fraud_missed_amount,
            count_if(NOT g.is_fraud)                                           AS legit_total,
            count_if(NOT g.is_fraud AND {FLAGGED})                             AS false_positives
        FROM {DECISIONS} t
        INNER JOIN {RAW} g ON g.tx_id = t.tx_id
        WHERE {in_window(w)} AND {raw_in_window(w)}
    """)[0]

    # DLQ'd transactions of the window (by the event_timestamp in their payload) and how many a replay recovered;
    # both sides limited to the window's real time, so neither table is scanned in full
    real_from, real_to = w["real_from"] - DLQ_MARGIN, w["real_to"] + DLQ_MARGIN
    unscored = query(f"""
        SELECT
            count(*)            AS failed,
            count(r.tx_id)      AS recovered
        FROM {DLQ} d
        LEFT JOIN (
            SELECT DISTINCT tx_id FROM {DECISIONS}
            WHERE produced_at BETWEEN {ts(real_from)} AND {ts(real_to)}
        ) r ON r.tx_id = d.tx_id
        WHERE d.dlq_topic = 'transactions-dlq' AND d.attempt = 0
          AND d.failed_at BETWEEN {ts(real_from)} AND {ts(real_to)}
          AND try(from_iso8601_timestamp(json_extract_scalar(d.raw_payload, '$.event_timestamp')))
              BETWEEN {ts(w['sim_from'])} AND {ts(w['sim_to'])}
    """)[0]

    trend = [] if w["empty"] else fill_buckets(query(f"""
        SELECT
            {bucket(w['bucket'])} AS time,
            count_if(t.decision = 'APPROVED') AS approved,
            count_if(t.decision = 'ALERT')    AS alert,
            count_if(t.decision = 'BLOCK')    AS block,
            coalesce(sum({AMOUNT}) FILTER (WHERE t.decision = 'BLOCK'), 0) AS blocked_amount
        FROM {DECISIONS} t
        WHERE {in_window(w)}
        GROUP BY 1
        ORDER BY 1
    """), w, {"approved": 0, "alert": 0, "block": 0, "blocked_amount": 0})

    return {
        "current": current,
        "previous": previous,
        "quality": quality,
        "unscored": {**unscored, "unscored": unscored["failed"] - unscored["recovered"]},
        "trend": trend,
        "bucket_seconds": w["bucket"],
        "sim_from": jsonable(w["sim_from"]),
        "sim_to": jsonable(w["sim_to"]),
    }
