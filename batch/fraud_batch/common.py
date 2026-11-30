"""Shared by the Spark jobs: Spark session on the Iceberg catalog, table names, the batch-day window.

A batch day D is a real calendar day in Vietnam time: produced_at in [D 00:00 +07, D+1 00:00 +07), or up to --until
when that is later (a benchmark run that crossed midnight is one batch day).
Business aggregates use the simulated clock (event_timestamp) instead; see build_silver.
"""
import argparse
import os
from datetime import date, datetime, time, timedelta, timezone

from pyspark.sql import SparkSession

VN = timezone(timedelta(hours=7))
VN_ZONE = "Asia/Ho_Chi_Minh"

CATALOG = "lake"
BRONZE = os.getenv("BRONZE_DB", "fraud")
SILVER = os.getenv("SILVER_DB", "fraud_silver")
GOLD = os.getenv("GOLD_DB", "fraud_gold")

# Exit code of a job that found nothing to do; the Airflow task treats it as "skipped".
NO_DATA_EXIT = 99


def table(db: str, name: str) -> str:
    return f"{CATALOG}.{db}.{name}"


def day_window(day: date, until: str = "") -> tuple[datetime, datetime]:
    """[start, end) of batch day `day` in UTC; `until` (ISO timestamp with offset) extends the end past midnight."""
    start = datetime.combine(day, time(0), VN).astimezone(timezone.utc)
    end = start + timedelta(days=1)
    if until:
        end = max(end, datetime.fromisoformat(until).astimezone(timezone.utc))
    return start, end


def ts_literal(ts: datetime) -> str:
    return f"TIMESTAMP '{ts.astimezone(timezone.utc):%Y-%m-%d %H:%M:%S}'"


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="batch day (Vietnam time), YYYY-MM-DD")
    parser.add_argument("--until", default="", help="end of the window when past the day's midnight (ISO timestamp)")
    return parser.parse_args(argv)


def parse_day(argv=None) -> date:
    return date.fromisoformat(parse_args(argv).date)


def spark_session(app: str) -> SparkSession:
    """Iceberg catalog `lake`: AWS Glue + S3 (default), or a local Hadoop catalog when ICEBERG_CATALOG=hadoop (tests)."""
    builder = (
        SparkSession.builder.appName(app)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "4g"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "64"))
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", os.environ["WAREHOUSE"])
    )
    if os.getenv("SPARK_JARS"):
        builder = builder.config("spark.jars", os.environ["SPARK_JARS"])
    if os.getenv("ICEBERG_CATALOG", "glue") == "hadoop":
        builder = builder.config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
    else:
        builder = (
            builder.config(f"spark.sql.catalog.{CATALOG}.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
            .config(f"spark.sql.catalog.{CATALOG}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
            .config(f"spark.sql.catalog.{CATALOG}.client.region", os.environ["AWS_REGION"])
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def write_day(df, name: str) -> None:
    """Replace the batch_date partition(s) present in df; create the table on first write."""
    if df.sparkSession.catalog.tableExists(name):
        df.writeTo(name).overwritePartitions()
    else:
        (df.writeTo(name).using("iceberg")
           .partitionedBy(df["batch_date"])
           .tableProperty("format-version", "2")
           .tableProperty("write.parquet.compression-codec", "zstd")
           .tableProperty("write.distribution-mode", "none")  # one batch_date per run: hash would use 1 writer
           .create())
