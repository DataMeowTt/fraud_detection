"""End-of-day insight report for one batch day, from the Gold marts.

    python -m fraud_batch.write_report --date 2026-11-26

Writes <REPORT_URI>/<date>.html (s3://... or a local folder) and the day's row of fraud_gold.daily_report;
the dashboard's Batch / Gold tab lists the days from that table and shows the report. A day without data still
gets a short report.
"""
import os
from datetime import datetime, timezone
from pathlib import Path

import boto3
import pandas as pd
from pyspark.sql import functions as F

from fraud_batch.common import GOLD, parse_day, spark_session, table, write_day
from fraud_batch.report import MARTS, build_context, render

HISTORY_DAYS = 7


def read_mart(spark, name: str, days: list) -> pd.DataFrame:
    full = table(GOLD, name)
    if not days or not spark.catalog.tableExists(full):  # no history yet / day without data before any Gold run
        return pd.DataFrame()
    return spark.table(full).filter(F.col("batch_date").isin(days)).toPandas()


def history(spark, day) -> list:
    full = table(GOLD, "mart_detection_daily")
    if not spark.catalog.tableExists(full):
        return []
    rows = (spark.table(full).filter(F.col("batch_date") < F.lit(day)).select("batch_date").distinct()
            .orderBy(F.col("batch_date").desc()).limit(HISTORY_DAYS).collect())
    return [r.batch_date for r in rows]


def plain(v):
    """numpy scalars (the report's numbers come from pandas) as Python ones: Spark refuses numpy.float64 for a double."""
    return v.item() if hasattr(v, "item") else v


def save_html(html: str, day) -> str:
    base = os.environ["REPORT_URI"].rstrip("/")
    uri = f"{base}/{day.isoformat()}.html"
    if uri.startswith("s3://"):
        bucket, key = uri[5:].split("/", 1)
        boto3.client("s3").put_object(Bucket=bucket, Key=key, Body=html.encode(),
                                      ContentType="text/html; charset=utf-8")
    else:
        Path(base).mkdir(parents=True, exist_ok=True)
        Path(uri).write_text(html, encoding="utf-8")
    return uri


def main() -> None:
    day = parse_day()
    spark = spark_session("write_report")
    past = history(spark, day)
    cur = {m: read_mart(spark, m, [day]) for m in MARTS}
    hist = {m: read_mart(spark, m, past) for m in ["mart_detection_daily"]}
    ctx = build_context(day, cur, hist, past)
    uri = save_html(render(ctx), day)

    row = {"batch_date": day, "generated_at": datetime.now(timezone.utc), "has_data": ctx["has_data"],
           "headline": ctx["headline"], "highlights": "\n".join(ctx.get("highlights", [])),
           "recommendations": "\n".join(ctx.get("recommendations", [])), "report_uri": uri,
           **{k: plain(v) for k, v in ctx.get("row", {}).items()}}
    schema = ("batch_date date, generated_at timestamp, has_data boolean, headline string, highlights string, "
              "recommendations string, report_uri string, n_tx long, n_fraud long, recall double, "
              "precision double, fpr double, amount_fraud_blocked long, amount_fraud_leaked long, "
              "worst_p99_ms double")
    columns = [c.split()[0] for c in schema.split(", ")]
    df = spark.createDataFrame([tuple(row.get(c) for c in columns)], schema)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{GOLD}")
    write_day(df, table(GOLD, "daily_report"))
    print(f"[report] {day}: {ctx['headline']} -> {uri}")


if __name__ == "__main__":
    main()
