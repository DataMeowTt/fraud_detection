"""Compact the small files Flink commits every checkpoint (60 s) in the batch day's partitions of fraud.*,
then expire old snapshots. Fewer files = less work for Athena (dashboard, Grafana, dbt) and Spark.

    python -m fraud_batch.maintain_bronze --date 2026-11-26

Safe while Flink is writing: compaction only rewrites existing files, and Flink only appends.
"""
from datetime import date, datetime, timedelta, timezone

from fraud_batch.common import BRONZE, CATALOG, day_window, parse_args, spark_session, ts_literal

# table -> time column its partitions are derived from
TABLES = {
    "raw_transactions": "produced_at",
    "decision_transactions": "produced_at",
    "enriched_transactions": "produced_at",
    "dlq_records": "failed_at",
}
KEEP_SNAPSHOTS_DAYS = 1
KEEP_LAST_SNAPSHOTS = 10


def main() -> None:
    args = parse_args()
    day = date.fromisoformat(args.date)
    start, end = day_window(day, args.until)
    expire_before = datetime.now(timezone.utc) - timedelta(days=KEEP_SNAPSHOTS_DAYS)
    spark = spark_session("maintain_bronze")
    for name, column in TABLES.items():
        identifier = f"{BRONZE}.{name}"
        if not spark.catalog.tableExists(f"{CATALOG}.{identifier}"):
            print(f"[maintain] {identifier}: missing, skipped")
            continue
        where = f"{column} >= {ts_literal(start)} AND {column} < {ts_literal(end)}"
        rewritten = spark.sql(f"""
            CALL {CATALOG}.system.rewrite_data_files(
                table => '{identifier}', where => "{where}", options => map('min-input-files', '2'))
        """).first()
        expired = spark.sql(f"""
            CALL {CATALOG}.system.expire_snapshots(
                table => '{identifier}', older_than => {ts_literal(expire_before)},
                retain_last => {KEEP_LAST_SNAPSHOTS})
        """).first()
        print(f"[maintain] {identifier}: {rewritten.rewritten_data_files_count} files -> "
              f"{rewritten.added_data_files_count}, {expired.deleted_data_files_count} expired data files")


if __name__ == "__main__":
    main()
