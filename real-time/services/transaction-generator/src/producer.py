from datetime import datetime, timezone

import orjson
from confluent_kafka import Producer

from src.config.settings import KAFKA_TOPIC, RULES_TOPIC
from src.utils.schema_validator import validate_transaction


def create_producer(bootstrap_servers: str) -> Producer:
    return Producer({
        "bootstrap.servers": bootstrap_servers,
        "acks": 1,
        "batch.size": 131072,
        "linger.ms": 5,
        "compression.type": "lz4",
    })


LABEL_FIELDS = ("is_fraud", "fraud_pattern")


def prepare(tx: dict) -> tuple[bytes, dict]:
    payload = {k: v for k, v in tx.items() if k not in LABEL_FIELDS}
    return tx["source_account_id"].encode(), payload


def send(producer: Producer, key: bytes, payload: dict) -> str:
    # stamped here, not in prepare(): payloads sit in the queue up to QUEUE_BUFFER_SECONDS before sending
    produced_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    payload["produced_at"] = produced_at
    validate_transaction(payload)
    producer.produce(KAFKA_TOPIC, key=key, value=orjson.dumps(payload))
    producer.poll(0)
    return produced_at


def send_rule(producer: Producer, rule: dict) -> None:
    producer.produce(RULES_TOPIC, key=rule["rule_id"].encode(), value=orjson.dumps(rule))
    producer.poll(0)
