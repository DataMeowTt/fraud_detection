"""ML layer quality: the XGBoost scores of the window's transactions against the generator's ground truth.

Only transactions that reached the ML scorer have an ml_score (rules / CEP decide the others first), so these
numbers are about the model alone; the whole pipeline's quality is on the overview.
"""
import json
import os
from functools import cache

import boto3
from fastapi import APIRouter

from athena import AWS_REGION, jsonable, query
from cache import ttl_cache
from sql import DECISIONS, FLAGGED, LATENCY_MS, RAW, bucket, fill_buckets
from sim_window import WINDOW, in_window, raw_in_window, sim_window

router = APIRouter()

MODEL_KEY = os.getenv("MODEL_KEY", "models/model_detection.json")
ALERT_MARGIN = 0.1  # FraudScorer.DEFAULT_ALERT_MARGIN: ALERT from threshold - margin, BLOCK from threshold
BINS = 100          # score histogram resolution; also the ROC / PR curve points


@cache
def model_threshold(bucket_name: str, key: str, etag: str) -> float | None:
    """The block threshold train_model.ipynb stores in the model file (read once per uploaded version)."""
    body = boto3.client("s3", region_name=AWS_REGION).get_object(Bucket=bucket_name, Key=key)["Body"].read()
    value = json.loads(body).get("learner", {}).get("attributes", {}).get("threshold")
    return float(value) if value is not None else None


def model_info() -> dict:
    bucket_name = os.getenv("S3_BUCKET")
    if not bucket_name:
        return {"key": MODEL_KEY, "error": "S3_BUCKET is not set"}
    try:
        head = boto3.client("s3", region_name=AWS_REGION).head_object(Bucket=bucket_name, Key=MODEL_KEY)
        threshold = model_threshold(bucket_name, MODEL_KEY, head["ETag"])
    except Exception as e:  # the page still shows the metrics without the model details
        return {"key": MODEL_KEY, "error": str(e)[:200]}
    return {
        "key": MODEL_KEY,
        "uploaded_at": jsonable(head["LastModified"]),
        "size_bytes": head["ContentLength"],
        "block_threshold": threshold,
        "alert_threshold": None if threshold is None else round(threshold - ALERT_MARGIN, 4),
    }


def curves(hist: list[dict]) -> dict:
    """ROC-AUC (trapezoid) and average precision from the score histogram, sweeping the cut-off from high to low."""
    pos = sum(h["fraud"] for h in hist)
    neg = sum(h["legit"] for h in hist)
    if not pos or not neg:
        return {"roc_auc": None, "pr_auc": None}
    tp = fp = 0
    roc_auc = pr_auc = 0.0
    for h in sorted(hist, key=lambda h: h["bin"], reverse=True):
        prev_tpr, prev_fpr, prev_recall = tp / pos, fp / neg, tp / pos
        tp += h["fraud"]
        fp += h["legit"]
        tpr, fpr = tp / pos, fp / neg
        roc_auc += (fpr - prev_fpr) * (tpr + prev_tpr) / 2
        if tp + fp:
            pr_auc += (tp / pos - prev_recall) * tp / (tp + fp)
    return {"roc_auc": round(roc_auc, 4), "pr_auc": round(pr_auc, 4)}


@router.get("/api/model-health")
@ttl_cache
def model_health(minutes: int = WINDOW):
    w = sim_window(minutes)
    model = model_info()
    if w["empty"]:
        return {"empty": True, "model": model}

    scored = f"""
        FROM {DECISIONS} t
        INNER JOIN {RAW} g ON g.tx_id = t.tx_id
        WHERE t.ml_score IS NOT NULL AND {in_window(w)} AND {raw_in_window(w)}
    """

    # one row per (score bin, label): the confusion matrix, the curves and the histogram all come from it
    rows = query(f"""
        SELECT
            least(CAST(floor(t.ml_score * {BINS}) AS integer), {BINS - 1}) AS bin,
            g.is_fraud                                                     AS is_fraud,
            count(*)                                                       AS n,
            count_if({FLAGGED})                                            AS flagged
        {scored}
        GROUP BY 1, 2
    """)

    by_bin = {b: {"bin": b, "fraud": 0, "legit": 0} for b in range(BINS)}
    cm = {"tp": 0, "fp": 0, "tn": 0, "fn": 0}
    for r in rows:
        if r["is_fraud"]:
            by_bin[r["bin"]]["fraud"] += r["n"]
            cm["tp"] += r["flagged"]
            cm["fn"] += r["n"] - r["flagged"]
        else:
            by_bin[r["bin"]]["legit"] += r["n"]
            cm["fp"] += r["flagged"]
            cm["tn"] += r["n"] - r["flagged"]
    hist = [{**h, "score": round(h["bin"] / BINS, 2)} for h in by_bin.values()]

    trend = fill_buckets(query(f"""
        SELECT
            {bucket(w['bucket'])}                                     AS time,
            count(*)                                                  AS scored,
            count_if(g.is_fraud AND {FLAGGED})                        AS tp,
            count_if({FLAGGED})                                       AS flagged,
            count_if(g.is_fraud)                                      AS fraud,
            approx_percentile({LATENCY_MS}, 0.5)                      AS p50_ms,
            approx_percentile({LATENCY_MS}, 0.99)                     AS p99_ms
        {scored}
        GROUP BY 1
        ORDER BY 1
    """), w, {"scored": 0, "tp": 0, "flagged": 0, "fraud": 0, "p50_ms": None, "p99_ms": None})
    for p in trend:
        p["precision"] = round(p["tp"] / p["flagged"], 4) if p["flagged"] else None
        p["recall"] = round(p["tp"] / p["fraud"], 4) if p["fraud"] else None

    return {
        "empty": False,
        "model": model,
        "confusion": cm,
        **curves(hist),
        "histogram": hist,
        "trend": trend,
        "bucket_seconds": w["bucket"],
        "sim_from": jsonable(w["sim_from"]),
        "sim_to": jsonable(w["sim_to"]),
    }
