from fastapi import APIRouter

from athena import query
from cache import ttl_cache
from sql import AMOUNT, DECISIONS, DETECTOR, FLAGGED, RAW
from sim_window import WINDOW, in_window, raw_in_window, sim_window

router = APIRouter()


@router.get("/api/intelligence")
@ttl_cache
def intelligence(minutes: int = WINDOW):
    w = sim_window(minutes)
    joined = f"""
        FROM {DECISIONS} t
        INNER JOIN {RAW} g ON g.tx_id = t.tx_id
        WHERE {in_window(w)} AND {raw_in_window(w)}
    """
    patterns = query(f"""
        SELECT
            g.fraud_pattern                                              AS pattern,
            count(*)                                                     AS total,
            count_if({FLAGGED})                                          AS caught,
            count_if({FLAGGED} AND t.cep_pattern IS NULL)                AS by_rule,
            count_if({FLAGGED} AND t.cep_pattern IS NOT NULL)            AS by_cep,
            coalesce(sum(CAST(g.amount AS double)) FILTER (WHERE t.decision = 'APPROVED'), 0) AS missed_amount
        {joined} AND g.is_fraud
        GROUP BY g.fraud_pattern ORDER BY total DESC
    """)

    heatmap = query(f"""
        SELECT
            g.fraud_pattern             AS pattern,
            hour(t.event_time)          AS hour,
            count(*)                    AS total,
            count_if({FLAGGED})         AS caught
        {joined} AND g.is_fraud
        GROUP BY 1, 2 ORDER BY 1, 2
    """)

    amounts = query(f"""
        SELECT
            CAST(pow(10, floor(log10(greatest({AMOUNT}, 1)))) AS bigint) AS bucket,
            count_if(t.decision = 'APPROVED') AS approved,
            count_if(t.decision = 'ALERT')    AS alert,
            count_if(t.decision = 'BLOCK')    AS block
        FROM {DECISIONS} t
        WHERE {in_window(w)}
        GROUP BY 1 ORDER BY 1
    """)

    channels = query(f"""
        SELECT
            g.channel                AS channel,
            count(*)                 AS total,
            count_if({FLAGGED})      AS flagged,
            count_if(g.is_fraud)     AS fraud,
            coalesce(sum(CAST(g.amount AS double)) FILTER (WHERE g.is_fraud), 0) AS fraud_amount
        {joined}
        GROUP BY g.channel ORDER BY total DESC
    """)

    points = query(f"""
        SELECT
            g.gps_lat AS lat,
            g.gps_lon AS lon,
            t.decision AS decision,
            {DETECTOR} AS detector,
            {AMOUNT} AS amount,
            t.tx_id AS tx_id
        {joined} AND {FLAGGED}
        ORDER BY t.event_time DESC
        LIMIT 800
    """)

    return {"patterns": patterns, "heatmap": heatmap, "amounts": amounts, "channels": channels, "points": points}
