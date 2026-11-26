from datetime import datetime, timezone

import clickhouse_connect

from src.settings import CLICKHOUSE_HOST

RAW_TX_COLS = [
    "tx_id", "event_timestamp", "produced_at", "amount", "txn_type", "channel",
    "source_account_id", "card_type",
    "counterparty_type", "target_account_id", "merchant_id", "mcc",
    "is_new_device", "is_jailbroken", "gps_lat", "gps_lon", "ip_prefix",
    "session_duration", "failed_login_count", "failed_pin_count",
    "is_fraud", "fraud_pattern",
]

TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"


def get_client():
    return clickhouse_connect.get_client(host=CLICKHOUSE_HOST, port=8123)


def parse_utc(value: str) -> datetime:
    # tz-aware on purpose: clickhouse-connect reads a naive datetime as the host's local time
    return datetime.strptime(value, TIMESTAMP_FORMAT).replace(tzinfo=timezone.utc)


def flatten(tx: dict) -> list:
    source, target, behavior = tx["source_account"], tx["target_account"], tx["behavior"]
    return [
        tx["tx_id"], parse_utc(tx["event_timestamp"]), parse_utc(tx["produced_at"]),
        tx["amount"], tx["txn_type"], tx["channel"],
        source["source_account_id"], source["card_type"],
        tx["counterparty_type"], target["target_account_id"],
        target["merchant_id"], target["mcc"],
        tx["is_new_device"], tx["is_jailbroken"], tx["gps_lat"], tx["gps_lon"], tx["ip_prefix"],
        behavior["session_duration"], behavior["failed_login_count"], behavior["failed_pin_count"],
        tx["is_fraud"], tx["fraud_pattern"],
    ]


def insert_raw_transactions(client, txs: list[dict]) -> None:
    client.insert("fraud_detection.raw_transactions", [flatten(tx) for tx in txs], column_names=RAW_TX_COLS)
