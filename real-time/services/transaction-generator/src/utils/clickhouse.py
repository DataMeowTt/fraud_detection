import os
from datetime import datetime, timezone

import clickhouse_connect

CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "localhost")

ACCOUNTS_COLS = [
    "account_id", "avg_amount", "home_lat", "home_lon", "home_ip_prefix",
    "device_id", "device_os_version", "device_is_rooted",
    "opened_at", "occupation", "segment", "kyc_level", "kyc_status",
    "daily_limit", "monthly_limit", "is_mule",
]

BLACKLIST_COLS = ["account_id", "source", "reason", "listed_at"]

GROUND_TRUTH_COLS = [
    "tx_id", "simulation_timestamp", "produced_at", "source_account_id", "target_account_id",
    "amount", "channel", "payment_method",
    "location_lat", "location_lon", "location_ip",
    "device_id", "device_os_version", "device_is_rooted",
    "pin_retry_count", "session_duration_sec",
    "is_fraud", "fraud_pattern",
]

TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"


def get_client():
    return clickhouse_connect.get_client(host=CLICKHOUSE_HOST, port=8123)


def insert_accounts(client, accounts: list[dict]) -> None:
    client.command("TRUNCATE TABLE IF EXISTS fraud_detection.accounts")
    rows = [[acc[col] for col in ACCOUNTS_COLS] for acc in accounts]
    client.insert("fraud_detection.accounts", rows, column_names=ACCOUNTS_COLS)


def insert_blacklist(client, entries: list[dict]) -> None:
    client.command("TRUNCATE TABLE IF EXISTS fraud_detection.account_blacklist")
    rows = [[e[col] for col in BLACKLIST_COLS] for e in entries]
    client.insert("fraud_detection.account_blacklist", rows, column_names=BLACKLIST_COLS)


def read_accounts(client) -> list[dict]:
    result = client.query(f"SELECT {', '.join(ACCOUNTS_COLS)} FROM fraud_detection.accounts")
    return [dict(zip(ACCOUNTS_COLS, row)) for row in result.result_rows]


def read_blacklist(client) -> list[str]:
    result = client.query("SELECT account_id FROM fraud_detection.account_blacklist ORDER BY account_id")
    return [row[0] for row in result.result_rows]


def flatten_ground_truth(tx: dict) -> list:
    return [
        tx["tx_id"],
        # timestamps are UTC; a naive datetime would be read as the host's local time by clickhouse-connect
        datetime.strptime(tx["simulation_timestamp"], TIMESTAMP_FORMAT).replace(tzinfo=timezone.utc),
        datetime.strptime(tx["produced_at"], TIMESTAMP_FORMAT).replace(tzinfo=timezone.utc),
        tx["source_account_id"],
        tx["target_account_id"],
        tx["amount"],
        tx["channel"],
        tx["payment_method"],
        tx["location"]["lat"],
        tx["location"]["lon"],
        tx["location"]["ip_address"],
        tx["device"]["device_id"],
        tx["device"]["os_version"],
        tx["device"]["is_rooted_jailbroken"],
        tx["behavioral_raw"]["pin_retry_count"],
        tx["behavioral_raw"]["session_duration_sec"],
        tx.get("is_fraud", False),
        tx.get("fraud_pattern", "NONE"),
    ]


def insert_ground_truth_batch(client, batch: list[dict]) -> None:
    rows = [flatten_ground_truth(tx) for tx in batch]
    client.insert("fraud_detection.ground_true_transactions", rows, column_names=GROUND_TRUTH_COLS)
