"""Email the outcome of a batch run (SNS topic NOTIFY_TOPIC_ARN, subscribed by email in Terraform).

    python -m fraud_batch.notify --days 2026-12-01=success,2026-12-02=failed

Sent by deploy/run.sh at the end of a run started for a benchmark (instance tag Notify=true): for each batch day,
the DAG's state and, when it succeeded, the day's row of fraud_gold.daily_report (headline, highlights,
recommendations) read through Athena. Plain text: the full report stays in S3 and in the dashboard's Batch / Gold tab.
"""
import argparse
import os
import time

import boto3

GOLD = os.getenv("GOLD_DB", "fraud_gold")
WORKGROUP = os.getenv("ATHENA_DBT_WORKGROUP", "fraud-detection-dbt")


def athena_rows(sql: str) -> list[dict]:
    athena = boto3.client("athena")
    qid = athena.start_query_execution(QueryString=sql, WorkGroup=WORKGROUP)["QueryExecutionId"]
    while True:
        state = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]["State"]
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(1)
    if state != "SUCCEEDED":
        return []
    rows = athena.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"]
    header = [c.get("VarCharValue") for c in rows[0]["Data"]]
    return [dict(zip(header, (c.get("VarCharValue") for c in r["Data"]))) for r in rows[1:]]


def pct(v, digits: int = 2) -> str:
    return "–" if v in (None, "") else f"{float(v) * 100:.{digits}f}%"


def billions(v) -> str:
    return "–" if v in (None, "") else f"{float(v) / 1e9:,.1f} tỷ ₫"


def day_section(day: str, state: str, report: dict | None, bucket: str) -> str:
    lines = [f"■ Batch day {day}: {'THÀNH CÔNG' if state == 'success' else 'LỖI (' + state + ')'}"]
    if report:
        lines.append(report.get("headline") or "")
        if report.get("has_data") == "true":
            lines.append(f"  {int(report['n_tx']):,} giao dịch · {int(report['n_fraud']):,} gian lận · "
                         f"recall {pct(report['recall'])} · precision {pct(report['precision'])} · "
                         f"FPR {pct(report['fpr'], 3)}")
            lines.append(f"  Chặn {billions(report['amount_fraud_blocked'])} · lọt {billions(report['amount_fraud_leaked'])} · "
                         f"p99 tệ nhất {report.get('worst_p99_ms') or '–'} ms")
        for title, key in (("Điểm chính", "highlights"), ("Khuyến nghị", "recommendations")):
            if report.get(key):
                lines.append(f"  {title}:")
                lines += [f"   - {x}" for x in report[key].split("\n") if x]
        lines.append(f"  Báo cáo: s3://{bucket}/reports/daily/{day}.html")
    lines.append(f"  Log Airflow: s3://{bucket}/batch-logs/{day}/")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--days", required=True, help="day=state pairs, comma-separated (state: success, failed, ...)")
    args = parser.parse_args()
    days = dict(pair.split("=", 1) for pair in args.days.split(","))
    topic, bucket = os.environ.get("NOTIFY_TOPIC_ARN"), os.environ["S3_BUCKET"]
    if not topic:
        print("[notify] NOTIFY_TOPIC_ARN is not set: no email")
        return

    ok = [d for d, s in days.items() if s == "success"]
    reports = {}
    if ok:
        listed = ", ".join(f"DATE '{d}'" for d in ok)
        for r in athena_rows(f"SELECT * FROM {GOLD}.daily_report WHERE batch_date IN ({listed})"):
            reports[r["batch_date"]] = r

    failed = len(days) - len(ok)
    first = reports.get(ok[0]) if ok else None
    subject = (f"[fraud-detection] Batch {', '.join(days)}: "
               + (f"{failed} ngày lỗi" if failed else f"xong · recall {pct(first['recall']) if first else '–'}"))
    body = "\n\n".join([
        "Batch tự chạy sau khi Benchmark 6h kết thúc.",
        *(day_section(d, s, reports.get(d), bucket) for d, s in days.items()),
        "Xem chi tiết: dashboard → tab Batch / Gold (cần stack-node đang bật). Batch-node tự tắt ngay sau email này.",
    ])
    boto3.client("sns").publish(TopicArn=topic, Subject=subject[:100], Message=body)
    print(f"[notify] sent: {subject}")


if __name__ == "__main__":
    main()
