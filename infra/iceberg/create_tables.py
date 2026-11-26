"""Create the Iceberg tables of the Glue database "fraud" (idempotent: existing tables are skipped).

    AWS_PROFILE=fraud-detection python create_tables.py            # show what would be created
    AWS_PROFILE=fraud-detection python create_tables.py --apply    # create the missing tables

Schemas mirror the former ClickHouse tables (removed; see git history of real-time/infra/clickhouse/initdb/).
Only change: enriched_transactions gets produced_at, its partition column.
"""
import argparse

from pyiceberg.catalog import load_catalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table.sorting import SortField, SortOrder
from pyiceberg.transforms import DayTransform, HourTransform, IdentityTransform
from pyiceberg.types import (
    BooleanType, DecimalType, DoubleType, FloatType, IntegerType, ListType, LongType, NestedField,
    StringType, TimestamptzType,
)

REGION = "ap-southeast-1"
DATABASE = "fraud"

# Same names and order as FeatureExtractor.FEATURE_NAMES
FEATURES = [
    "tx_count_1h", "tx_count_3h", "hour_of_day",
    "is_credit", "is_gambling",
    "log_amount_ratio_24h", "log_amount_ratio_7d", "log_amount_ratio_30d",
    "time_since_last_tx_sec", "distance_from_last_km", "ip_changed",
    "is_new_target", "same_target_count_1h", "target_receiving_3h",
    "session_duration", "failed_pin_count", "failed_login_count",
    "persona_code", "is_p2p", "is_jewelry",
    "retiree_merchant_ratio", "risky_merchant_ratio", "new_target_ratio", "credit_spend_ratio_3h",
]

PROPERTIES = {
    "format-version": "2",
    "write.format.default": "parquet",
    "write.parquet.compression-codec": "zstd",
    "write.target-file-size-bytes": str(256 * 1024 * 1024),
    "write.distribution-mode": "hash",
    "write.metadata.delete-after-commit.enabled": "true",
    "write.metadata.previous-versions-max": "100",
}


def schema(*columns):
    """columns: (name, type, required); field ids are assigned in order from 1."""
    return Schema(*[NestedField(i, name, typ, required=req) for i, (name, typ, req) in enumerate(columns, 1)])


def field_id(s: Schema, name: str) -> int:
    return s.find_field(name).field_id


def by_hour(s: Schema, column: str) -> PartitionSpec:
    return PartitionSpec(PartitionField(field_id(s, column), 1000, HourTransform(), f"{column}_hour"))


def by_day(s: Schema, column: str) -> PartitionSpec:
    return PartitionSpec(PartitionField(field_id(s, column), 1000, DayTransform(), f"{column}_day"))


def sorted_by(s: Schema, column: str) -> SortOrder:
    return SortOrder(SortField(source_id=field_id(s, column), transform=IdentityTransform()))


raw = schema(
    ("tx_id", StringType(), True),
    ("event_timestamp", TimestamptzType(), True),
    ("produced_at", TimestamptzType(), True),
    ("amount", DecimalType(18, 2), True),
    ("txn_type", StringType(), False),
    ("channel", StringType(), False),
    ("source_account_id", StringType(), False),
    ("card_type", StringType(), False),
    ("counterparty_type", StringType(), False),
    ("target_account_id", StringType(), False),
    ("merchant_id", StringType(), False),
    ("mcc", StringType(), False),
    ("is_new_device", BooleanType(), False),
    ("is_jailbroken", BooleanType(), False),
    ("gps_lat", DoubleType(), False),
    ("gps_lon", DoubleType(), False),
    ("ip_prefix", StringType(), False),
    ("session_duration", FloatType(), False),
    ("failed_login_count", IntegerType(), False),
    ("failed_pin_count", IntegerType(), False),
    ("is_fraud", BooleanType(), False),
    ("fraud_pattern", StringType(), False),
)

decision = schema(
    ("tx_id", StringType(), True),
    ("source_account_id", StringType(), False),
    ("target_account_id", StringType(), False),
    ("amount", DecimalType(18, 2), False),
    ("rule_hit", StringType(), False),
    ("cep_pattern", StringType(), False),
    ("ml_score", FloatType(), False),
    ("event_time", TimestamptzType(), False),
    ("produced_at", TimestamptzType(), True),
    ("decided_at", TimestamptzType(), True),
    ("decision", StringType(), True),        # APPROVED | ALERT | BLOCK
    ("kafka_at", TimestamptzType(), False),  # broker LogAppendTime
)

enriched = schema(
    ("tx_id", StringType(), True),
    ("produced_at", TimestamptzType(), True),
    *[(name, FloatType(), False) for name in FEATURES],  # NULL = missing feature (NaN for the model)
    ("ml_score", FloatType(), True),
)

dlq = schema(
    ("dlq_topic", StringType(), True),       # transactions-dlq | rules-updates-dlq
    ("source_topic", StringType(), False),
    ("partition", IntegerType(), False),     # -1 for PROCESS-stage records
    ("offset", LongType(), False),
    ("stage", StringType(), False),          # DESERIALIZE | PROCESS
    ("error_type", StringType(), False),     # INVALID_JSON | SCHEMA_VIOLATION | MAPPING_ERROR | PROCESSING_ERROR
    ("error_message", StringType(), False),
    ("tx_id", StringType(), False),
    ("attempt", IntegerType(), False),
    ("raw_payload", StringType(), False),
    ("failed_at", TimestamptzType(), True),
)

accounts = Schema(
    NestedField(1, "account_id", StringType(), required=True),
    NestedField(2, "avg_amount_24h", LongType(), required=False),
    NestedField(3, "avg_amount_7d", LongType(), required=False),
    NestedField(4, "avg_amount_30d", LongType(), required=False),
    NestedField(5, "home_lat", DoubleType(), required=False),
    NestedField(6, "home_lon", DoubleType(), required=False),
    NestedField(7, "home_ip_prefix", StringType(), required=False),
    NestedField(8, "account_age", LongType(), required=False),   # days at the simulation start date
    NestedField(9, "persona", StringType(), required=False),     # STUDENT | EMPLOYEE | MERCHANT | RETIREE
    NestedField(10, "kyc_level", StringType(), required=False),  # BASIC | BIOMETRIC_VERIFIED
    NestedField(11, "kyc_status", StringType(), required=False),  # VERIFIED | PENDING | EXPIRED
    NestedField(12, "familiar_account", ListType(13, StringType(), element_required=True), required=False),
)

TABLES = {
    "raw_transactions": (raw, by_hour(raw, "produced_at"), sorted_by(raw, "event_timestamp")),
    "decision_transactions": (decision, by_hour(decision, "produced_at"), sorted_by(decision, "event_time")),
    "enriched_transactions": (enriched, by_hour(enriched, "produced_at"), SortOrder()),
    "dlq_records": (dlq, by_day(dlq, "failed_at"), sorted_by(dlq, "failed_at")),
    "accounts": (accounts, PartitionSpec(), SortOrder()),
}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true", help="create the missing tables")
    args = parser.parse_args()

    catalog = load_catalog("glue", type="glue", **{"glue.region": REGION, "s3.region": REGION})

    for name, (table_schema, spec, order) in TABLES.items():
        identifier = f"{DATABASE}.{name}"
        if catalog.table_exists(identifier):
            print(f"= {identifier}: exists, skipped")
            continue
        partition = ", ".join(f"{f.transform}({table_schema.find_column_name(f.source_id)})" for f in spec.fields) or "none"
        print(f"+ {identifier}: {len(table_schema.fields)} columns, partition {partition}")
        if args.apply:
            table = catalog.create_table(identifier, schema=table_schema, partition_spec=spec,
                                         sort_order=order, properties=PROPERTIES)
            print(f"  created at {table.location()}")

    if not args.apply:
        print("\nDry run. Re-run with --apply to create the tables marked +.")


if __name__ == "__main__":
    main()
