from fastapi import APIRouter

from athena import query
from cache import ttl_cache
from sql import ACCOUNTS, AMOUNT, DECISIONS, DETECTOR, FLAGGED
from sim_window import WINDOW, in_window, sim_window

router = APIRouter()


@router.get("/api/accounts/risk")
@ttl_cache
def account_risk(minutes: int = WINDOW):
    w = sim_window(minutes)
    sources = query(f"""
        SELECT
            t.source_account_id                                  AS account_id,
            count(*)                                             AS flagged,
            count_if(t.decision = 'BLOCK')                       AS blocked,
            sum({AMOUNT})                                        AS flagged_amount,
            array_join(array_agg(DISTINCT {DETECTOR}), '|')      AS detectors,
            max(t.event_time)                                    AS last_flagged,
            arbitrary(a.persona)                                 AS persona,
            arbitrary(a.kyc_status)                              AS kyc_status
        FROM {DECISIONS} t
        LEFT JOIN {ACCOUNTS} a ON a.account_id = t.source_account_id
        WHERE {in_window(w)} AND {FLAGGED}
        GROUP BY t.source_account_id
        ORDER BY flagged DESC, flagged_amount DESC
        LIMIT 15
    """)
    for s in sources:
        s["detectors"] = s["detectors"].split("|") if s["detectors"] else []

    receivers = query(f"""
        SELECT
            t.target_account_id                                       AS account_id,
            count(*)                                                  AS attempts,
            count_if(t.decision = 'APPROVED')                         AS got_through,
            coalesce(sum({AMOUNT}) FILTER (WHERE t.decision = 'APPROVED'), 0)  AS received_amount,
            coalesce(sum({AMOUNT}) FILTER (WHERE t.decision != 'APPROVED'), 0) AS stopped_amount,
            count(DISTINCT t.source_account_id)                       AS senders,
            1                                                         AS is_blacklisted
        FROM {DECISIONS} t
        WHERE {in_window(w)} AND starts_with(t.target_account_id, 'BL_ACC_')
        GROUP BY t.target_account_id
        ORDER BY received_amount DESC, attempts DESC
        LIMIT 15
    """)

    return {"sources": sources, "receivers": receivers}
