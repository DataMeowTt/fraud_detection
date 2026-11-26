from datetime import datetime, timedelta, timezone

from fastapi import APIRouter, HTTPException, Query

from athena import TIME_FORMAT, query, ts
from cache import ttl_cache
from sql import ACCOUNTS, AMOUNT, DECISIONS, DETECTOR, FLAGGED, LATENCY_MS, RAW, hour_of
from sim_window import WINDOW, in_window, raw_in_window, sim_window

router = APIRouter()


@router.get("/api/alerts")
@ttl_cache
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
            {AMOUNT}                AS amount,
            t.decision              AS decision,
            t.rule_hit              AS rule_hit,
            t.cep_pattern           AS cep_pattern,
            {DETECTOR}              AS detector,
            {LATENCY_MS}            AS latency_ms,
            g.channel               AS channel,
            g.txn_type              AS txn_type,
            g.is_fraud              AS is_fraud,
            g.fraud_pattern         AS fraud_pattern
        FROM {DECISIONS} t
        INNER JOIN {RAW} g ON g.tx_id = t.tx_id
        WHERE {in_window(w)} AND {raw_in_window(w)} AND {FLAGGED}
          AND (? = '' OR t.decision = ?)
        ORDER BY t.event_time DESC
        LIMIT {limit}
    """, decision, decision)
    return {"alerts": rows}


# produced_at (from /api/alerts) names the hour partition holding the transaction, so only that one is read
@router.get("/api/transactions/{tx_id}")
@ttl_cache
def transaction_detail(tx_id: str, produced_at: str = Query(..., description="produced_at of the transaction")):
    try:
        hour_from, hour_to = hour_of(produced_at)
    except ValueError:
        raise HTTPException(422, f"produced_at is not a timestamp: {produced_at!r}")
    in_hour = f"BETWEEN {ts(hour_from)} AND {ts(hour_to)}"
    rows = query(f"""
        SELECT
            t.tx_id AS tx_id, t.event_time AS event_time, t.produced_at AS produced_at, t.decided_at AS decided_at,
            t.source_account_id AS source_account_id, t.target_account_id AS target_account_id,
            {AMOUNT} AS amount, t.decision AS decision,
            t.rule_hit AS rule_hit, t.cep_pattern AS cep_pattern, {DETECTOR} AS detector,
            {LATENCY_MS} AS latency_ms,
            g.channel AS channel, g.txn_type AS txn_type, g.counterparty_type AS counterparty_type,
            g.card_type AS card_type,
            g.merchant_id AS merchant_id, g.mcc AS mcc,
            g.gps_lat AS gps_lat, g.gps_lon AS gps_lon, g.ip_prefix AS ip_prefix,
            g.is_new_device AS is_new_device, g.is_jailbroken AS is_jailbroken,
            g.session_duration AS session_duration,
            g.failed_login_count AS failed_login_count, g.failed_pin_count AS failed_pin_count,
            g.is_fraud AS is_fraud, g.fraud_pattern AS fraud_pattern
        FROM {DECISIONS} t
        LEFT JOIN (SELECT * FROM {RAW} WHERE produced_at {in_hour}) g ON g.tx_id = t.tx_id
        WHERE t.tx_id = ? AND t.produced_at {in_hour}
        LIMIT 1
    """, tx_id)
    if not rows:
        raise HTTPException(404, f"transaction {tx_id} not found")
    tx = rows[0]

    accounts = query(f"""
        SELECT
            a.account_id AS account_id, a.persona AS persona,
            a.kyc_level AS kyc_level, a.kyc_status AS kyc_status,
            a.account_age AS account_age,
            a.avg_amount_24h AS avg_amount_24h, a.avg_amount_7d AS avg_amount_7d, a.avg_amount_30d AS avg_amount_30d,
            a.home_lat AS home_lat, a.home_lon AS home_lon, a.home_ip_prefix AS home_ip_prefix,
            cardinality(a.familiar_account) AS familiar_accounts
        FROM {ACCOUNTS} a
        WHERE a.account_id IN (?, ?)
    """, tx["source_account_id"], tx["target_account_id"])
    by_id = {a["account_id"]: a for a in accounts}

    # the source's previous transactions: 1 real hour back is 60 simulated days
    recent = f"BETWEEN {ts(hour_from - timedelta(hours=1))} AND {ts(hour_to)}"
    event_time = datetime.strptime(tx["event_time"], TIME_FORMAT).replace(tzinfo=timezone.utc)
    history = query(f"""
        SELECT
            t.tx_id AS tx_id, t.event_time AS event_time, t.target_account_id AS target_account_id,
            {AMOUNT} AS amount, t.decision AS decision, {DETECTOR} AS detector,
            g.channel AS channel, g.gps_lat AS gps_lat, g.gps_lon AS gps_lon
        FROM {DECISIONS} t
        LEFT JOIN (SELECT * FROM {RAW} WHERE produced_at {recent}) g ON g.tx_id = t.tx_id
        WHERE t.source_account_id = ?
          AND t.produced_at {recent}
          AND t.event_time <= {ts(event_time)}
        ORDER BY t.event_time DESC
        LIMIT 10
    """, tx["source_account_id"])

    # blacklisted receivers (BL_ACC_xxxxx) are not in the account pool
    target = by_id.get(tx["target_account_id"]) or {
        "account_id": tx["target_account_id"], "is_blacklisted": tx["target_account_id"].startswith("BL_ACC_")}
    return {
        "transaction": tx,
        "source_account": by_id.get(tx["source_account_id"]),
        "target_account": target,
        "source_history": history,
    }
