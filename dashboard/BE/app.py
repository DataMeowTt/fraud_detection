"""
Fraud Detection Dashboard API
Business / fraud-operations metrics read from the real-time pipeline's ClickHouse tables
(transactions, ground_true_transactions, accounts, account_blacklist, dlq_records).

Business time is the simulated clock (transactions.event_time = the transaction's simulation_timestamp):
the generator replays ~1-4 simulated hours per real second and every run starts from an empty pipeline,
so ClickHouse always holds exactly one run. Windows are measured back from the run's latest event time.
"""

import json
import os
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware

CLICKHOUSE_URL = os.getenv("CLICKHOUSE_URL", "http://localhost:8123")
CLICKHOUSE_DB = os.getenv("CLICKHOUSE_DB", "fraud_detection")

app = FastAPI(title="Fraud Detection Dashboard API", version="3.1.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# Which detector produced a decision: CEP pattern, rule (blacklist rules grouped into one), or none
DETECTOR = """multiIf(
    t.cep_pattern IS NOT NULL, concat('CEP · ', t.cep_pattern),
    startsWith(t.rule_hit, 'BLACKLIST_'), 'RULE · BLACKLIST',
    t.rule_hit IS NOT NULL, concat('RULE · ', t.rule_hit),
    'NONE')"""

IN_WINDOW = "t.event_time BETWEEN {sim_from:DateTime64(3)} AND {sim_to:DateTime64(3)}"
FLAGGED = "t.decision != 'APPROVED'"
BUCKET = "toStartOfInterval(t.event_time, INTERVAL {bucket:UInt32} SECOND)"

# zero-fills empty buckets so charts span the whole window instead of only the buckets that had data
FILL_BUCKETS = """WITH FILL
    FROM toStartOfInterval({sim_from:DateTime64(3)}, INTERVAL {bucket:UInt32} SECOND)
    TO toStartOfInterval({sim_to:DateTime64(3)}, INTERVAL {bucket:UInt32} SECOND) + toIntervalSecond({bucket:UInt32})
    STEP toIntervalSecond({bucket:UInt32})"""

NICE_BUCKETS = [60, 300, 900, 1800, 3600, 7200, 10800, 21600, 43200, 86400, 172800, 604800]

WINDOW = Query(0, ge=0, le=525600, description="Simulated minutes back from the latest event; 0 = whole run")


def query(sql: str, **params) -> list[dict]:
    args = {
        "database": CLICKHOUSE_DB,
        "output_format_json_quote_64bit_integers": 0,
        "output_format_json_quote_decimals": 0,
        **{f"param_{k}": v for k, v in params.items()},
    }
    request = urllib.request.Request(
        f"{CLICKHOUSE_URL}/?{urllib.parse.urlencode(args)}",
        data=(sql + "\nFORMAT JSON").encode(),
    )
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            return json.load(response)["data"]
    except urllib.error.HTTPError as e:
        raise HTTPException(502, f"ClickHouse error: {e.read().decode(errors='replace')[:400]}")
    except OSError as e:
        raise HTTPException(503, f"ClickHouse unreachable at {CLICKHOUSE_URL}: {e}")


def fmt(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def sim_window(minutes: int, buckets: int = 60) -> dict:
    """Query params for a window of `minutes` simulated minutes ending at the latest event (0 = whole run)."""
    run = query("SELECT toString(min(event_time)) AS first, toString(max(event_time)) AS last, count() AS n FROM transactions")[0]
    if not run["n"]:
        epoch = "1970-01-01 00:00:00.000"
        return {"sim_from": epoch, "sim_to": epoch, "bucket": 60, "empty": True, "span": 0}
    first, last = datetime.fromisoformat(run["first"]), datetime.fromisoformat(run["last"])
    start = max(first, last - timedelta(minutes=minutes)) if minutes else first
    span = max((last - start).total_seconds(), 60)
    bucket = next((b for b in NICE_BUCKETS if b >= span / buckets), NICE_BUCKETS[-1])
    return {"sim_from": fmt(start), "sim_to": fmt(last), "bucket": bucket, "empty": False, "span": span,
            "run_first": fmt(first)}


def params(w: dict) -> dict:
    return {"sim_from": w["sim_from"], "sim_to": w["sim_to"], "bucket": w["bucket"]}


@app.get("/api/health")
def health():
    query("SELECT 1 AS ok")
    return {"status": "ONLINE", "clickhouse": CLICKHOUSE_URL}


@app.get("/api/clock")
def clock():
    return query("""
        SELECT
            count()                     AS transactions,
            min(event_time)             AS sim_first,
            max(event_time)             AS sim_last,
            min(produced_at)            AS run_started,
            max(produced_at)            AS last_received
        FROM transactions
    """)[0]


@app.get("/api/overview")
def overview(minutes: int = WINDOW):
    w = sim_window(minutes)
    totals = """
            count()                                              AS total,
            sum(toFloat64(t.amount))                             AS total_amount,
            countIf(t.decision = 'BLOCK')                        AS blocked,
            sumIf(toFloat64(t.amount), t.decision = 'BLOCK')     AS blocked_amount,
            countIf(t.decision = 'ALERT')                        AS alerts,
            sumIf(toFloat64(t.amount), t.decision = 'ALERT')     AS alert_amount,
            countIf(t.decision = 'APPROVED')                     AS approved
    """
    current = query(f"SELECT {totals} FROM transactions t WHERE {IN_WINDOW}", **params(w))[0]

    # the same length of simulated time just before the window, only when the run covers all of it
    previous = None
    if minutes and not w["empty"]:
        start, end = datetime.fromisoformat(w["sim_from"]), datetime.fromisoformat(w["sim_to"])
        prev_start = start - (end - start)
        if prev_start >= datetime.fromisoformat(w["run_first"]):
            prev = {"sim_from": fmt(prev_start), "sim_to": fmt(start - timedelta(milliseconds=1)), "bucket": w["bucket"]}
            previous = query(f"SELECT {totals} FROM transactions t WHERE {IN_WINDOW}", **prev)[0]

    quality = query(f"""
        SELECT
            countIf(g.is_fraud)                                              AS fraud_total,
            countIf(g.is_fraud AND {FLAGGED})                                AS fraud_caught,
            sumIf(toFloat64(g.amount), g.is_fraud AND t.decision = 'APPROVED') AS fraud_missed_amount,
            countIf(NOT g.is_fraud)                                          AS legit_total,
            countIf(NOT g.is_fraud AND {FLAGGED})                            AS false_positives
        FROM transactions t
        INNER JOIN ground_true_transactions g ON g.tx_id = t.tx_id
        WHERE {IN_WINDOW}
    """, **params(w))[0]

    unscored = query("""
        SELECT
            count()                                                       AS failed,
            countIf(tx_id IN (SELECT tx_id FROM transactions))            AS recovered
        FROM dlq_records
        WHERE dlq_topic = 'transactions-dlq' AND attempt = 0
          AND ({minutes:UInt32} = 0 OR parseDateTime64BestEffortOrNull(JSONExtractString(raw_payload, 'simulation_timestamp'), 3)
              BETWEEN {sim_from:DateTime64(3)} AND {sim_to:DateTime64(3)})
    """, minutes=minutes, **params(w))[0]

    trend = [] if w["empty"] else query(f"""
        SELECT
            {BUCKET} AS time,
            countIf(t.decision = 'APPROVED') AS approved,
            countIf(t.decision = 'ALERT')    AS alert,
            countIf(t.decision = 'BLOCK')    AS block,
            sumIf(toFloat64(t.amount), t.decision = 'BLOCK') AS blocked_amount
        FROM transactions t
        WHERE {IN_WINDOW}
        GROUP BY time
        ORDER BY time {FILL_BUCKETS}
    """, **params(w))

    return {
        "current": current,
        "previous": previous,
        "quality": quality,
        "unscored": {**unscored, "unscored": unscored["failed"] - unscored["recovered"]},
        "trend": trend,
        "bucket_seconds": w["bucket"],
        "sim_from": w["sim_from"],
        "sim_to": w["sim_to"],
    }


@app.get("/api/intelligence")
def intelligence(minutes: int = WINDOW):
    w = sim_window(minutes)
    joined = f"""
        FROM transactions t
        INNER JOIN ground_true_transactions g ON g.tx_id = t.tx_id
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
        FROM transactions t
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
            g.location_lat AS lat,
            g.location_lon AS lon,
            toString(t.decision) AS decision,
            {DETECTOR} AS detector,
            toFloat64(t.amount) AS amount,
            t.tx_id AS tx_id
        {joined} AND {FLAGGED}
        ORDER BY t.event_time DESC
        LIMIT 800
    """, **params(w))

    return {"patterns": patterns, "heatmap": heatmap, "amounts": amounts, "channels": channels, "points": points}


@app.get("/api/rules")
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
        FROM transactions t
        INNER JOIN ground_true_transactions g ON g.tx_id = t.tx_id
        WHERE {IN_WINDOW} AND {FLAGGED}
        GROUP BY detector ORDER BY hits DESC
    """, **params(w))

    trend_rows = [] if w["empty"] else query(f"""
        SELECT
            {DETECTOR} AS detector,
            {BUCKET} AS time,
            count() AS hits
        FROM transactions t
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


@app.get("/api/alerts")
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
            g.payment_method        AS payment_method,
            g.is_fraud              AS is_fraud,
            g.fraud_pattern         AS fraud_pattern
        FROM transactions t
        INNER JOIN ground_true_transactions g ON g.tx_id = t.tx_id
        WHERE {IN_WINDOW} AND {FLAGGED}
          AND ({{decision:String}} = '' OR toString(t.decision) = {{decision:String}})
        ORDER BY t.event_time DESC
        LIMIT {{limit:UInt32}}
    """, decision=decision, limit=limit, **params(w))
    return {"alerts": rows}


@app.get("/api/transactions/{tx_id}")
def transaction_detail(tx_id: str):
    rows = query(f"""
        SELECT
            t.tx_id AS tx_id, t.event_time AS event_time, t.produced_at AS produced_at, t.decided_at AS decided_at,
            t.source_account_id AS source_account_id, t.target_account_id AS target_account_id,
            toFloat64(t.amount) AS amount, toString(t.decision) AS decision,
            t.rule_hit AS rule_hit, t.cep_pattern AS cep_pattern, {DETECTOR} AS detector,
            dateDiff('millisecond', t.produced_at, t.decided_at) AS latency_ms,
            g.channel AS channel, g.payment_method AS payment_method,
            g.location_lat AS location_lat, g.location_lon AS location_lon, g.location_ip AS location_ip,
            g.device_id AS device_id, g.device_os_version AS device_os_version,
            g.device_is_rooted AS device_is_rooted,
            g.pin_retry_count AS pin_retry_count, g.session_duration_sec AS session_duration_sec,
            g.is_fraud AS is_fraud, g.fraud_pattern AS fraud_pattern
        FROM transactions t
        LEFT JOIN ground_true_transactions g ON g.tx_id = t.tx_id
        WHERE t.tx_id = {{tx_id:String}}
        LIMIT 1
    """, tx_id=tx_id)
    if not rows:
        raise HTTPException(404, f"transaction {tx_id} not found")
    tx = rows[0]

    accounts = query("""
        SELECT
            a.account_id AS account_id, toString(a.segment) AS segment,
            toString(a.kyc_level) AS kyc_level, toString(a.kyc_status) AS kyc_status,
            a.occupation AS occupation, a.opened_at AS opened_at,
            a.avg_amount AS avg_amount, a.daily_limit AS daily_limit,
            a.is_mule AS is_mule, a.device_id AS home_device_id,
            a.home_lat AS home_lat, a.home_lon AS home_lon,
            b.account_id != '' AS is_blacklisted,
            if(b.account_id != '', toString(b.source), '') AS blacklist_source,
            b.reason AS blacklist_reason
        FROM accounts a
        LEFT JOIN account_blacklist b ON b.account_id = a.account_id
        WHERE a.account_id IN ({source:String}, {target:String})
    """, source=tx["source_account_id"], target=tx["target_account_id"])
    by_id = {a["account_id"]: a for a in accounts}

    history = query(f"""
        SELECT
            t.tx_id AS tx_id, t.event_time AS event_time, t.target_account_id AS target_account_id,
            toFloat64(t.amount) AS amount, toString(t.decision) AS decision, {DETECTOR} AS detector,
            g.channel AS channel, g.location_lat AS location_lat, g.location_lon AS location_lon
        FROM transactions t
        LEFT JOIN ground_true_transactions g ON g.tx_id = t.tx_id
        WHERE t.source_account_id = {{source:String}}
          AND t.event_time <= {{at:DateTime64(3)}}
        ORDER BY t.event_time DESC
        LIMIT 10
    """, source=tx["source_account_id"], at=tx["event_time"])

    return {
        "transaction": tx,
        "source_account": by_id.get(tx["source_account_id"]),
        "target_account": by_id.get(tx["target_account_id"]),
        "source_history": history,
    }


@app.get("/api/accounts/risk")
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
            any(toString(a.segment))                    AS segment,
            any(toString(a.kyc_status))                 AS kyc_status,
            any(a.is_mule)                              AS is_mule
        FROM transactions t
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
            any(a.is_mule)                                           AS is_mule,
            any(b.account_id != '')                                  AS is_blacklisted,
            any(if(b.account_id != '', toString(b.source), ''))      AS blacklist_source
        FROM transactions t
        LEFT JOIN accounts a ON a.account_id = t.target_account_id
        LEFT JOIN account_blacklist b ON b.account_id = t.target_account_id
        WHERE {IN_WINDOW} AND (a.is_mule OR b.account_id != '')
        GROUP BY account_id
        ORDER BY received_amount DESC, attempts DESC
        LIMIT 15
    """, **params(w))

    return {"sources": sources, "receivers": receivers}
