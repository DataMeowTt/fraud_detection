from fastapi import APIRouter, HTTPException, Query

from clickhouse import query
from sql import DETECTOR, FLAGGED, IN_WINDOW
from sim_window import WINDOW, params, sim_window

router = APIRouter()


@router.get("/api/alerts")
def alerts(minutes: int = WINDOW,
           decision: str = Query("", pattern="^(|ALERT|BLOCK)$"),
           limit: int = Query(200, ge=1, le=1000)):
    w = sim_window(minutes)
    rows = query(f"""
        SELECT
            t.tx_id                 AS tx_id,
            t.event_time            AS event_time,
            t.produced_at           AS produced_at,
            t.source_account_id     AS source_account_id,
            t.target_account_id     AS target_account_id,
            toFloat64(t.amount)     AS amount,
            toString(t.decision)    AS decision,
            t.rule_hit              AS rule_hit,
            t.cep_pattern           AS cep_pattern,
            {DETECTOR}              AS detector,
            dateDiff('millisecond', t.produced_at, t.decided_at) AS latency_ms,
            g.channel               AS channel,
            g.txn_type              AS txn_type,
            g.is_fraud              AS is_fraud,
            g.fraud_pattern         AS fraud_pattern
        FROM decision_transactions t
        INNER JOIN raw_transactions g ON g.tx_id = t.tx_id
        WHERE {IN_WINDOW} AND {FLAGGED}
          AND ({{decision:String}} = '' OR toString(t.decision) = {{decision:String}})
        ORDER BY t.event_time DESC
        LIMIT {{limit:UInt32}}
    """, decision=decision, limit=limit, **params(w))
    return {"alerts": rows}


@router.get("/api/transactions/{tx_id}")
def transaction_detail(tx_id: str):
    rows = query(f"""
        SELECT
            t.tx_id AS tx_id, t.event_time AS event_time, t.produced_at AS produced_at, t.decided_at AS decided_at,
            t.source_account_id AS source_account_id, t.target_account_id AS target_account_id,
            toFloat64(t.amount) AS amount, toString(t.decision) AS decision,
            t.rule_hit AS rule_hit, t.cep_pattern AS cep_pattern, {DETECTOR} AS detector,
            dateDiff('millisecond', t.produced_at, t.decided_at) AS latency_ms,
            g.channel AS channel, g.txn_type AS txn_type, g.counterparty_type AS counterparty_type,
            g.card_type AS card_type,
            g.merchant_id AS merchant_id, g.mcc AS mcc,
            g.gps_lat AS gps_lat, g.gps_lon AS gps_lon, g.ip_prefix AS ip_prefix,
            g.is_new_device AS is_new_device, g.is_jailbroken AS is_jailbroken,
            g.session_duration AS session_duration,
            g.failed_login_count AS failed_login_count, g.failed_pin_count AS failed_pin_count,
            g.is_fraud AS is_fraud, g.fraud_pattern AS fraud_pattern
        FROM decision_transactions t
        LEFT JOIN raw_transactions g ON g.tx_id = t.tx_id
        WHERE t.tx_id = {{tx_id:String}}
        LIMIT 1
    """, tx_id=tx_id)
    if not rows:
        raise HTTPException(404, f"transaction {tx_id} not found")
    tx = rows[0]

    accounts = query("""
        SELECT
            a.account_id AS account_id, toString(a.persona) AS persona,
            toString(a.kyc_level) AS kyc_level, toString(a.kyc_status) AS kyc_status,
            a.account_age AS account_age,
            a.avg_amount_24h AS avg_amount_24h, a.avg_amount_7d AS avg_amount_7d, a.avg_amount_30d AS avg_amount_30d,
            a.home_lat AS home_lat, a.home_lon AS home_lon, a.home_ip_prefix AS home_ip_prefix,
            length(a.familiar_account) AS familiar_accounts
        FROM accounts a
        WHERE a.account_id IN ({source:String}, {target:String})
    """, source=tx["source_account_id"], target=tx["target_account_id"])
    by_id = {a["account_id"]: a for a in accounts}

    history = query(f"""
        SELECT
            t.tx_id AS tx_id, t.event_time AS event_time, t.target_account_id AS target_account_id,
            toFloat64(t.amount) AS amount, toString(t.decision) AS decision, {DETECTOR} AS detector,
            g.channel AS channel, g.gps_lat AS gps_lat, g.gps_lon AS gps_lon
        FROM decision_transactions t
        LEFT JOIN raw_transactions g ON g.tx_id = t.tx_id
        WHERE t.source_account_id = {{source:String}}
          AND t.event_time <= {{at:DateTime64(3)}}
        ORDER BY t.event_time DESC
        LIMIT 10
    """, source=tx["source_account_id"], at=tx["event_time"])

    # blacklisted receivers (BL_ACC_xxxxx) are not in the account pool
    target = by_id.get(tx["target_account_id"]) or {
        "account_id": tx["target_account_id"], "is_blacklisted": tx["target_account_id"].startswith("BL_ACC_")}
    return {
        "transaction": tx,
        "source_account": by_id.get(tx["source_account_id"]),
        "target_account": target,
        "source_history": history,
    }
