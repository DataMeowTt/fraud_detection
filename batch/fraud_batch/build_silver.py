"""Bronze (fraud.*) -> Silver (fraud_silver.*) for one batch day.

    python -m fraud_batch.build_silver --date 2026-11-26

transactions   1 row per labelled transaction: raw ⟕ decision on tx_id, deduplicated, with derived columns
ml_features    enriched (24 features + ml_score) + ground-truth label
dlq_records    the day's DLQ records
accounts       account pool snapshot (not partitioned, replaced every run)
quality_checks data quality results; an ERROR check that fails makes the job fail after writing them

Exits with NO_DATA_EXIT when the day has no raw transactions.
"""
import sys
from datetime import date

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from fraud_batch.common import (
    BRONZE, NO_DATA_EXIT, SILVER, VN_ZONE, day_window, parse_args, spark_session, table, write_day,
)
from fraud_batch.domain import CITY_COORDS, FEATURES, INTENDED_LAYER, MCC_GROUP

NO_DECISION_MAX_RATE = 0.001
FEATURE_NULL_MAX_RATE = 0.2
# features that are null by design outside P2P transfers (a merchant always receives a lot: the count says nothing):
# their null rate is measured on P2P transactions only
P2P_ONLY_FEATURES = {"target_receiving_3h"}


def mapping(values: dict, column):
    return F.create_map(*[F.lit(x) for kv in values.items() for x in kv])[column]


def nearest_city(lat, lon):
    candidates = [F.struct((F.pow(lat - c_lat, 2) + F.pow(lon - c_lon, 2)).alias("d"), F.lit(name).alias("city"))
                  for name, (c_lat, c_lon) in CITY_COORDS.items()]
    return F.when(lat.isNotNull() & lon.isNotNull(), F.array_min(F.array(*candidates))["city"])


def millis(later, earlier):
    return (F.unix_micros(later) - F.unix_micros(earlier)) / 1000.0


def latest(df: DataFrame, order_col: str) -> DataFrame:
    """One row per tx_id (Flink AT_LEAST_ONCE recovery can write a decision twice): the latest by order_col."""
    w = Window.partitionBy("tx_id").orderBy(F.col(order_col).desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def nonblank(column: str):
    return F.col(column).isNotNull() & (F.col(column) != "")


def transactions(raw: DataFrame, decisions: DataFrame, batch_date) -> DataFrame:
    d = decisions.select("tx_id", "decision", "rule_hit", "cep_pattern", "ml_score", "kafka_at", "decided_at")
    t = raw.join(d, "tx_id", "left")
    local_event = F.from_utc_timestamp("event_timestamp", VN_ZONE)
    pattern = F.coalesce(F.col("fraud_pattern"), F.lit("NONE"))
    flagged = F.col("decision").isin("ALERT", "BLOCK")
    is_fraud = F.coalesce(F.col("is_fraud"), F.lit(False))
    decided_by = (F.when(F.col("decision").isNull(), "NO_DECISION")
                   .when(nonblank("rule_hit"), "RULE")
                   .when(nonblank("cep_pattern"), "CEP")
                   .when(F.col("ml_score").isNotNull(), "ML")
                   .otherwise("UNSCORED"))
    detector = (F.when(nonblank("rule_hit"), F.col("rule_hit"))
                 .when(nonblank("cep_pattern"), F.col("cep_pattern"))
                 .when(F.col("ml_score").isNotNull(), "ML"))
    amount = F.col("amount").cast("long")
    sim_hour = F.hour(local_event)
    return (
        t.select(
            F.lit(batch_date).cast("date").alias("batch_date"),
            "tx_id", "produced_at", "event_timestamp",
            F.to_date(local_event).alias("sim_date"),
            sim_hour.alias("sim_hour"),
            F.when(sim_hour < 6, "NIGHT").when(sim_hour < 12, "MORNING").when(sim_hour < 18, "AFTERNOON")
             .otherwise("EVENING").alias("day_part"),
            amount.alias("amount"),
            F.when(amount < 1_000_000, "<1M").when(amount < 10_000_000, "1M-10M")
             .when(amount < 50_000_000, "10M-50M").when(amount < 300_000_000, "50M-300M")
             .otherwise(">300M").alias("amount_bucket"),
            "txn_type", "channel", "counterparty_type", "card_type",
            "source_account_id", "target_account_id", "merchant_id", "mcc",
            mapping(MCC_GROUP, F.col("mcc")).alias("mcc_group"),
            "is_new_device", "is_jailbroken", "gps_lat", "gps_lon",
            nearest_city(F.col("gps_lat"), F.col("gps_lon")).alias("city"),
            "ip_prefix", "session_duration", "failed_login_count", "failed_pin_count",
            is_fraud.alias("is_fraud"),
            pattern.alias("fraud_pattern"),
            mapping(INTENDED_LAYER, pattern).alias("intended_layer"),
            F.col("decision").isNotNull().alias("has_decision"),
            "decision", "rule_hit", "cep_pattern", "ml_score",
            decided_by.alias("decided_by"),
            detector.alias("detector"),
            F.coalesce(flagged, F.lit(False)).alias("is_flagged"),
            F.when(is_fraud & flagged, "TP").when(is_fraud, "FN").when(flagged, "FP").otherwise("TN").alias("outcome"),
            F.when(is_fraud & flagged,
                   F.when(mapping(INTENDED_LAYER, pattern) == "ML", decided_by == "ML")
                    .otherwise(detector == pattern)).alias("caught_by_intended_layer"),
            "kafka_at", "decided_at",
            millis(F.col("decided_at"), F.coalesce("kafka_at", "produced_at")).alias("latency_ms"),
            millis(F.col("kafka_at"), F.col("produced_at")).alias("queue_ms"),
            millis(F.col("decided_at"), F.col("kafka_at")).alias("process_ms"),
        )
    )


def ml_features(enriched: DataFrame, raw: DataFrame, batch_date) -> DataFrame:
    labels = raw.select("tx_id", "is_fraud", F.coalesce("fraud_pattern", F.lit("NONE")).alias("fraud_pattern"),
                        F.to_date(F.from_utc_timestamp("event_timestamp", VN_ZONE)).alias("sim_date"))
    return (enriched.join(labels, "tx_id", "left")
            .select(F.lit(batch_date).cast("date").alias("batch_date"), "tx_id", "produced_at", "sim_date",
                    *FEATURES, "ml_score", "is_fraud", "fraud_pattern"))


def accounts(src: DataFrame) -> DataFrame:
    age = F.col("account_age")
    return src.select(
        "account_id", "persona", "kyc_level", "kyc_status",
        age.alias("account_age_days"),
        F.when(age < 30, "<30d").when(age < 365, "30d-1y").otherwise(">1y").alias("age_bucket"),
        nearest_city(F.col("home_lat"), F.col("home_lon")).alias("home_city"),
        "home_lat", "home_lon", "home_ip_prefix",
        "avg_amount_24h", "avg_amount_7d", "avg_amount_30d", "familiar_account",
    )


def quality_checks(spark: SparkSession, batch_date, raw, decisions, tx: DataFrame, feats: DataFrame) -> DataFrame:
    tx_stats = tx.agg(
        F.count("*").alias("n"),
        F.count_if(F.col("amount") <= 0).alias("bad_amount"),
        F.count_if(F.col("event_timestamp").isNull()).alias("no_event_time"),
        F.count_if(~F.col("has_decision")).alias("no_decision"),
    ).first()
    raw_dups = raw.count() - tx_stats.n
    decision_dups = decisions.count() - decisions.select("tx_id").distinct().count()
    scored = tx.filter("decided_by = 'ML'").select("tx_id")
    enriched_not_ml = feats.select("tx_id").subtract(scored).count()
    n_feats = feats.count()
    p2p = F.col("is_p2p") == 1
    null_rates = feats.agg(
        *[F.count_if(F.col(f).isNull() & p2p if f in P2P_ONLY_FEATURES else F.col(f).isNull()).alias(f)
          for f in FEATURES],
        F.count_if(p2p).alias("n_p2p"),
    ).first() if n_feats else None

    rows = [
        ("raw_duplicates", "INFO", raw_dups, None),
        ("decision_duplicates", "INFO", decision_dups, None),
        ("non_positive_amount", "ERROR", tx_stats.bad_amount, 0.0),
        ("missing_event_timestamp", "ERROR", tx_stats.no_event_time, 0.0),
        ("no_decision_rate", "WARN", tx_stats.no_decision / tx_stats.n if tx_stats.n else 0.0, NO_DECISION_MAX_RATE),
        ("enriched_without_ml_decision", "WARN", enriched_not_ml, 0.0),
    ]
    for f in FEATURES:
        n = (null_rates.n_p2p if f in P2P_ONLY_FEATURES else n_feats) if n_feats else 0
        rate = null_rates[f] / n if n else 0.0
        rows.append((f"feature_null_rate:{f}", "WARN", rate, FEATURE_NULL_MAX_RATE))
    data = [(name, level, float(value), threshold, threshold is None or float(value) <= threshold)
            for name, level, value, threshold in rows]
    return (spark.createDataFrame(data, "check_name string, level string, value double, threshold double, passed boolean")
            .select(F.lit(batch_date).cast("date").alias("batch_date"), "*"))


def main() -> None:
    args = parse_args()
    day = date.fromisoformat(args.date)
    start, end = day_window(day, args.until)
    spark = spark_session("build_silver")
    in_day = (F.col("produced_at") >= F.lit(start)) & (F.col("produced_at") < F.lit(end))

    raw = spark.table(table(BRONZE, "raw_transactions")).filter(in_day)
    if raw.isEmpty():
        print(f"[silver] {day}: no raw transactions, nothing to do")
        sys.exit(NO_DATA_EXIT)
    raw = raw.persist()
    decisions = spark.table(table(BRONZE, "decision_transactions")).filter(in_day).persist()
    enriched = spark.table(table(BRONZE, "enriched_transactions")).filter(in_day)

    raw_unique = latest(raw, "produced_at")
    tx = transactions(raw_unique, latest(decisions, "decided_at"), day).persist()
    feats = ml_features(latest(enriched, "produced_at"), raw_unique, day).persist()

    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{SILVER}")
    write_day(tx, table(SILVER, "transactions"))
    write_day(feats, table(SILVER, "ml_features"))
    dlq = (spark.table(table(BRONZE, "dlq_records"))
           .filter((F.col("failed_at") >= F.lit(start)) & (F.col("failed_at") < F.lit(end)))
           .select(F.lit(day).cast("date").alias("batch_date"), "*"))
    write_day(dlq, table(SILVER, "dlq_records"))
    accounts(spark.table(table(BRONZE, "accounts"))).writeTo(table(SILVER, "accounts")).using("iceberg").createOrReplace()

    checks = quality_checks(spark, day, raw, decisions, tx, feats)
    write_day(checks, table(SILVER, "quality_checks"))
    for c in checks.collect():
        print(f"[silver] check {c.check_name:<40} {c.level:<5} value={c.value:.6g} passed={c.passed}")
    failed = [c.check_name for c in checks.collect() if c.level == "ERROR" and not c.passed]
    print(f"[silver] {day}: {tx.count():,} transactions, {feats.count():,} feature rows")
    if failed:
        raise SystemExit(f"[silver] ERROR checks failed: {', '.join(failed)}")


if __name__ == "__main__":
    main()
