import os
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from functools import cache

import redis
from fastapi import APIRouter, HTTPException, Query

from athena import TIME_FORMAT, query, ts
from cache import ttl_cache
from sql import ACCOUNTS, AMOUNT, DECISIONS, DETECTOR, FLAGGED, LATENCY_MS, RAW
from sim_window import WINDOW, in_window, raw_in_window, sim_window

router = APIRouter()

TX_SLACK = timedelta(seconds=10)    # around the transaction's produced_at (raw and decision carry the same one)
HISTORY_BACK = timedelta(hours=1)   # the sender's history: 1 real hour is 60 simulated days in demo, 4 hours in a benchmark
PROFILE_INT = ("account_age", "avg_amount_24h", "avg_amount_7d", "avg_amount_30d")
PROFILE_FLOAT = ("home_lat", "home_lon")


def timestamp(value: str) -> datetime:
    """A timestamp as the API returns it (UTC, naive or with an offset)."""
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


@cache
def feature_store() -> redis.Redis:
    return redis.Redis(host=os.getenv("REDIS_HOST", "redis"), port=int(os.getenv("REDIS_PORT", "6379")),
                       decode_responses=True, socket_timeout=2)


def account_profiles(ids: list[str]) -> dict:
    """Account profiles from the Redis feature store (account:<id>, real-time/infra/aws/redis/load_accounts.py):
    milliseconds instead of an Athena scan of fraud.accounts. Athena only when Redis is unreachable or was loaded
    before the profile had the KYC/home fields."""
    try:
        pipe = feature_store().pipeline(transaction=False)
        for account_id in ids:
            pipe.hgetall(f"account:{account_id}")
        hashes = pipe.execute()
    except redis.RedisError:
        hashes = None
    if hashes is not None and all(not h or "kyc_level" in h for h in hashes):
        return {account_id: profile(account_id, h) for account_id, h in zip(ids, hashes) if h}
    rows = query(f"""
        SELECT
            a.account_id AS account_id, a.persona AS persona,
            a.kyc_level AS kyc_level, a.kyc_status AS kyc_status,
            a.account_age AS account_age,
            a.avg_amount_24h AS avg_amount_24h, a.avg_amount_7d AS avg_amount_7d, a.avg_amount_30d AS avg_amount_30d,
            a.home_lat AS home_lat, a.home_lon AS home_lon, a.home_ip_prefix AS home_ip_prefix,
            cardinality(a.familiar_account) AS familiar_accounts
        FROM {ACCOUNTS} a
        WHERE a.account_id IN (?, ?)
    """, *ids)
    return {a["account_id"]: a for a in rows}


def profile(account_id: str, h: dict) -> dict:
    """A Redis hash (all strings, "" for null) in the shape of the Athena row."""
    def number(key, kind):
        return kind(h[key]) if h.get(key) else None
    return {
        "account_id": account_id, "persona": h.get("persona") or None,
        "kyc_level": h.get("kyc_level") or None, "kyc_status": h.get("kyc_status") or None,
        **{k: number(k, int) for k in PROFILE_INT}, **{k: number(k, float) for k in PROFILE_FLOAT},
        "home_ip_prefix": h.get("home_ip_prefix") or None,
        "familiar_accounts": len(h["familiar_account"].split(",")) if h.get("familiar_account") else 0,
    }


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
def transaction_detail(tx_id: str,
                       produced_at: str = Query(..., description="produced_at of the transaction"),
                       event_time: str = Query(..., description="event_time of the transaction"),
                       source: str = Query(..., description="source_account_id"),
                       target: str = Query(..., description="target_account_id")):
    # the alert queue row already has these, so the three lookups run at once instead of one after the other
    try:
        at, event = timestamp(produced_at), timestamp(event_time)
    except ValueError:
        raise HTTPException(422, f"not a timestamp: {produced_at!r} / {event_time!r}")
    # narrow produced_at ranges: Iceberg skips every data file whose min/max produced_at is outside them
    near = f"BETWEEN {ts(at - TX_SLACK)} AND {ts(at + TX_SLACK)}"
    recent = f"BETWEEN {ts(at - HISTORY_BACK)} AND {ts(at + TX_SLACK)}"
    with ThreadPoolExecutor(max_workers=3) as pool:
        tx_rows = pool.submit(query, f"""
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
            LEFT JOIN (SELECT * FROM {RAW} WHERE tx_id = ? AND produced_at {near}) g ON g.tx_id = t.tx_id
            WHERE t.tx_id = ? AND t.produced_at {near}
            LIMIT 1
        """, tx_id, tx_id)
        # the source's previous transactions; the raw side is cut to the same account so the join stays small
        history = pool.submit(query, f"""
            SELECT
                t.tx_id AS tx_id, t.event_time AS event_time, t.target_account_id AS target_account_id,
                {AMOUNT} AS amount, t.decision AS decision, {DETECTOR} AS detector,
                g.channel AS channel, g.gps_lat AS gps_lat, g.gps_lon AS gps_lon
            FROM {DECISIONS} t
            LEFT JOIN (SELECT tx_id, channel, gps_lat, gps_lon FROM {RAW}
                       WHERE source_account_id = ? AND produced_at {recent}) g ON g.tx_id = t.tx_id
            WHERE t.source_account_id = ?
              AND t.produced_at {recent}
              AND t.event_time <= {ts(event)}
            ORDER BY t.event_time DESC
            LIMIT 10
        """, source, source)
        by_id = pool.submit(account_profiles, [source, target])
        tx_rows, history, by_id = tx_rows.result(), history.result(), by_id.result()
    if not tx_rows:
        raise HTTPException(404, f"transaction {tx_id} not found")
    tx = tx_rows[0]

    # blacklisted receivers (BL_ACC_xxxxx) are not in the account pool
    target = by_id.get(tx["target_account_id"]) or {
        "account_id": tx["target_account_id"], "is_blacklisted": tx["target_account_id"].startswith("BL_ACC_")}
    return {
        "transaction": tx,
        "source_account": by_id.get(tx["source_account_id"]),
        "target_account": target,
        "source_history": history,
    }
