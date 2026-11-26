from datetime import datetime, timezone

import orjson
from confluent_kafka import Producer

from src.settings import RULES_TOPIC, TRANSACTIONS_TOPIC

LABEL_FIELDS = ("is_fraud", "fraud_pattern", "fraud_event_id", "noise")

# Flink still decides warmup txs but drops the decisions before its ClickHouse sink.
WARMUP_HEADER = ("x-warmup", b"1")


def create_producer(bootstrap_servers: str) -> Producer:
    return Producer({
        "bootstrap.servers": bootstrap_servers,
        "acks": 1,
        "batch.size": 131072,
        "linger.ms": 5,
        "compression.type": "lz4",
    })


def to_payload(tx: dict) -> dict:
    return {k: v for k, v in tx.items() if k not in LABEL_FIELDS}


# produced_at is stamped right before produce(): ticks wait in the queue for a few seconds before sending.
def send_transaction(producer: Producer, payload: dict, warmup: bool = False) -> str:
    produced_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    payload["produced_at"] = produced_at
    producer.produce(TRANSACTIONS_TOPIC, key=payload["source_account"]["source_account_id"].encode(),
                     value=orjson.dumps(payload), headers=[WARMUP_HEADER] if warmup else None)
    producer.poll(0)
    return produced_at


def send_rule(producer: Producer, rule: dict) -> None:
    producer.produce(RULES_TOPIC, key=rule["rule_id"].encode(), value=orjson.dumps(rule))
    producer.poll(0)
