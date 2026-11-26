from fastapi import APIRouter

from clickhouse import query
from sql import DETECTOR, FLAGGED, IN_WINDOW
from sim_window import WINDOW, params, sim_window

router = APIRouter()


@router.get("/api/intelligence")
def intelligence(minutes: int = WINDOW):
    w = sim_window(minutes)
    joined = f"""
        FROM decision_transactions t
        INNER JOIN raw_transactions g ON g.tx_id = t.tx_id
        WHERE {IN_WINDOW}
    """
    patterns = query(f"""
        SELECT
            g.fraud_pattern                                              AS pattern,
            count()                                                      AS total,
            countIf({FLAGGED})                                           AS caught,
            countIf({FLAGGED} AND t.cep_pattern IS NULL)                 AS by_rule,
            countIf({FLAGGED} AND t.cep_pattern IS NOT NULL)             AS by_cep,
            sumIf(toFloat64(g.amount), t.decision = 'APPROVED')          AS missed_amount
        {joined} AND g.is_fraud
        GROUP BY pattern ORDER BY total DESC
    """, **params(w))

    heatmap = query(f"""
        SELECT
            g.fraud_pattern             AS pattern,
            toHour(t.event_time)        AS hour,
            count()                     AS total,
            countIf({FLAGGED})          AS caught
        {joined} AND g.is_fraud
        GROUP BY pattern, hour ORDER BY pattern, hour
    """, **params(w))

    amounts = query(f"""
        SELECT
            toUInt64(pow(10, floor(log10(greatest(toFloat64(t.amount), 1))))) AS bucket,
            countIf(t.decision = 'APPROVED') AS approved,
            countIf(t.decision = 'ALERT')    AS alert,
            countIf(t.decision = 'BLOCK')    AS block
        FROM decision_transactions t
        WHERE {IN_WINDOW}
        GROUP BY bucket ORDER BY bucket
    """, **params(w))

    channels = query(f"""
        SELECT
            g.channel                AS channel,
            count()                  AS total,
            countIf({FLAGGED})       AS flagged,
            countIf(g.is_fraud)      AS fraud,
            sumIf(toFloat64(g.amount), g.is_fraud) AS fraud_amount
        {joined}
        GROUP BY channel ORDER BY total DESC
    """, **params(w))

    points = query(f"""
        SELECT
            g.gps_lat AS lat,
            g.gps_lon AS lon,
            toString(t.decision) AS decision,
            {DETECTOR} AS detector,
            toFloat64(t.amount) AS amount,
            t.tx_id AS tx_id
        {joined} AND {FLAGGED}
        ORDER BY t.event_time DESC
        LIMIT 800
    """, **params(w))

    return {"patterns": patterns, "heatmap": heatmap, "amounts": amounts, "channels": channels, "points": points}
