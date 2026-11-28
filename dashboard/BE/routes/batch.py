"""Batch / Gold tab: what the nightly batch (batch/) produced for a batch day D (a real day, Vietnam time).

    /api/batch/days          fraud_gold.daily_report, newest first (the day picker and the trend)
    /api/batch/day?date=D    the day's Gold marts, aggregated the way the tab shows them
    /api/batch/report?date=D the end-of-day HTML report the batch wrote to s3://<bucket>/reports/daily/D.html

Gold tables are small (one batch day is a few thousand rows at most), so a day costs ~10 Athena queries at the
10 MB minimum each. A batch day never changes once written: answers are cached.
"""
import os
import re
from concurrent.futures import ThreadPoolExecutor

import boto3
from fastapi import APIRouter, HTTPException, Query

from athena import AWS_REGION, query
from cache import ttl_cache

router = APIRouter(prefix="/api/batch")

GOLD = os.getenv("GOLD_DATABASE", "fraud_gold")
DAY = Query(..., pattern=r"^\d{4}-\d{2}-\d{2}$", description="batch day YYYY-MM-DD")


def missing_table(e: HTTPException) -> bool:
    """Before the first batch run the Gold tables don't exist yet."""
    return bool(re.search(r"does not exist|not found|TABLE_NOT_FOUND|EntityNotFound", str(e.detail), re.I))


@router.get("/days")
@ttl_cache
def days():
    try:
        rows = query(f"""
            SELECT batch_date, generated_at, has_data, headline, highlights, recommendations, report_uri,
                   n_tx, n_fraud, recall, precision, fpr, amount_fraud_blocked, amount_fraud_leaked, worst_p99_ms
            FROM {GOLD}.daily_report
            ORDER BY batch_date DESC
            LIMIT 60
        """)
    except HTTPException as e:
        if missing_table(e):
            return {"days": []}
        raise
    return {"days": [{**r, "batch_date": str(r["batch_date"])[:10]} for r in rows]}


# one query per block of the tab, run side by side
def day_queries(d: str) -> dict[str, str]:
    on_day = f"batch_date = DATE '{d}'"
    return {
        "patterns": f"""
            SELECT m.fraud_pattern, p.intended_layer AS layer, sum(m.n_fraud) AS n_fraud, sum(m.tp) AS tp,
                   sum(m.fn) AS fn, sum(m.amount_fraud_leaked) AS amount_fraud_leaked,
                   CAST(sum(m.tp) AS double) / nullif(sum(m.tp) + sum(m.fn), 0) AS recall
            FROM {GOLD}.mart_detection_daily m
            LEFT JOIN {GOLD}.dim_fraud_pattern p ON p.fraud_pattern = m.fraud_pattern
            WHERE m.{on_day} AND m.fraud_pattern <> 'NONE'
            GROUP BY 1, 2
            ORDER BY recall""",
        "hours": f"""
            SELECT sim_hour, sum(n_tx) AS n_tx, sum(n_fraud) AS n_fraud, sum(tp) AS tp, sum(fn) AS fn, sum(fp) AS fp
            FROM {GOLD}.mart_hourly_profile WHERE {on_day}
            GROUP BY 1 ORDER BY 1""",
        "ml_threshold": f"""
            SELECT threshold, precision, recall, f1, tp, fp
            FROM {GOLD}.mart_ml_threshold WHERE {on_day} ORDER BY threshold""",
        "score_dist": f"""
            SELECT score_bucket AS score, coalesce(sum(n_tx) FILTER (WHERE NOT is_fraud), 0) AS legit,
                   coalesce(sum(n_tx) FILTER (WHERE is_fraud), 0) AS fraud
            FROM {GOLD}.mart_ml_score_dist WHERE {on_day}
            GROUP BY 1 ORDER BY 1""",
        "drift": f"""
            SELECT feature, null_rate, mean, p50, p95, psi, baseline_batch_date
            FROM {GOLD}.mart_feature_drift WHERE {on_day}
            ORDER BY psi DESC NULLS LAST, null_rate DESC""",
        "mules": f"""
            SELECT account_id, is_pool_account, n_received, n_senders, n_victims, amount_fraud, amount_fraud_leaked,
                   n_fraud, n_flagged
            FROM {GOLD}.mart_mule_receivers WHERE {on_day} AND n_fraud > 0
            ORDER BY n_victims DESC, amount_fraud DESC LIMIT 10""",
        "segments": f"""
            SELECT persona, kyc_level, age_bucket, sum(n_accounts) AS n_accounts, sum(n_tx) AS n_tx,
                   sum(n_victims) AS n_victims, sum(amount_lost) AS amount_lost, sum(n_false_alarm) AS n_false_alarm
            FROM {GOLD}.mart_segment_risk WHERE {on_day}
            GROUP BY 1, 2, 3""",
        "ops": f"""
            SELECT real_hour, decided_by, n_tx, p50_ms, p95_ms, p99_ms, n_over_sla
            FROM {GOLD}.mart_ops_hourly WHERE {on_day} AND decided_by <> 'NO_DECISION'
            ORDER BY real_hour""",
        "quality": f"""
            SELECT source, name, level, value, threshold, passed
            FROM {GOLD}.mart_data_quality WHERE {on_day}""",
    }


@router.get("/day")
@ttl_cache
def day(date: str = DAY):
    report = [r for r in days()["days"] if r["batch_date"] == date]
    if not report:
        raise HTTPException(404, f"no batch output for {date}: run the batch for that day")
    if not report[0]["has_data"]:
        return {"report": report[0]}
    with ThreadPoolExecutor(max_workers=5) as pool:
        futures = {name: pool.submit(query, sql) for name, sql in day_queries(date).items()}
        return {"report": report[0], **{name: f.result() for name, f in futures.items()}}


@router.get("/report")
@ttl_cache
def report(date: str = DAY):
    bucket = os.getenv("S3_BUCKET")
    if not bucket:
        raise HTTPException(503, "S3_BUCKET is not set")
    s3 = boto3.client("s3", region_name=AWS_REGION)
    try:
        body = s3.get_object(Bucket=bucket, Key=f"reports/daily/{date}.html")["Body"].read()
    except s3.exceptions.NoSuchKey:
        raise HTTPException(404, f"no report for {date} in s3://{bucket}/reports/daily/")
    return {"html": body.decode("utf-8")}
