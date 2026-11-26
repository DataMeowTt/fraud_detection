from fastapi import APIRouter

from clickhouse import query
from sql import DETECTOR, FLAGGED, IN_WINDOW
from sim_window import WINDOW, params, sim_window

router = APIRouter()


@router.get("/api/accounts/risk")
def account_risk(minutes: int = WINDOW):
    w = sim_window(minutes)
    sources = query(f"""
        SELECT
            t.source_account_id                         AS account_id,
            count()                                     AS flagged,
            countIf(t.decision = 'BLOCK')               AS blocked,
            sum(toFloat64(t.amount))                    AS flagged_amount,
            groupUniqArray({DETECTOR})                  AS detectors,
            max(t.event_time)                           AS last_flagged,
            any(toString(a.persona))                    AS persona,
            any(toString(a.kyc_status))                 AS kyc_status
        FROM decision_transactions t
        LEFT JOIN accounts a ON a.account_id = t.source_account_id
        WHERE {IN_WINDOW} AND {FLAGGED}
        GROUP BY account_id
        ORDER BY flagged DESC, flagged_amount DESC
        LIMIT 15
    """, **params(w))

    receivers = query(f"""
        SELECT
            t.target_account_id                                      AS account_id,
            count()                                                  AS attempts,
            countIf(t.decision = 'APPROVED')                         AS got_through,
            sumIf(toFloat64(t.amount), t.decision = 'APPROVED')      AS received_amount,
            sumIf(toFloat64(t.amount), t.decision != 'APPROVED')     AS stopped_amount,
            uniqExact(t.source_account_id)                           AS senders,
            1                                                        AS is_blacklisted
        FROM decision_transactions t
        WHERE {IN_WINDOW} AND startsWith(t.target_account_id, 'BL_ACC_')
        GROUP BY account_id
        ORDER BY received_amount DESC, attempts DESC
        LIMIT 15
    """, **params(w))

    return {"sources": sources, "receivers": receivers}
