import argparse
import json
import signal
import sys
import uuid
from collections import Counter

import fastjsonschema # type: ignore
import orjson
from confluent_kafka import Consumer, Producer, TopicPartition

from src.config import (
    ATTEMPT_HEADER, CONSUMER_GROUP, DLQ_TOPIC, DLQ_TOPICS, KAFKA_BOOTSTRAP_SERVERS, MAX_ATTEMPTS,
    SCHEMA_PATH, TRANSACTIONS_TOPIC,
)
from src.clickhouse import insert_parked
from src.fixes import FIXES
from src.replayer import DlqMessage, decide_replay, matches, parse_time, parked_record

ERROR_TYPES = ["INVALID_JSON", "SCHEMA_VIOLATION", "MAPPING_ERROR", "PROCESSING_ERROR"]


def read_topic(topic: str) -> list[DlqMessage]:
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": f"dlq-tool-{uuid.uuid4().hex}",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    try:
        metadata = consumer.list_topics(topic, timeout=10)
        if topic not in metadata.topics or metadata.topics[topic].error is not None:
            sys.exit(f"[dlq] topic {topic!r} not found on {KAFKA_BOOTSTRAP_SERVERS}")

        remaining = {}
        assignments = []
        for partition in metadata.topics[topic].partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)
            if high > low:
                remaining[partition] = high
                assignments.append(TopicPartition(topic, partition, low))
        consumer.assign(assignments)

        messages = []
        while remaining:
            msg = consumer.poll(5.0)
            if msg is None:
                break
            if msg.error():
                continue
            messages.append(to_dlq_message(msg))
            if msg.offset() + 1 >= remaining.get(msg.partition(), 0):
                remaining.pop(msg.partition(), None)
        if remaining:
            print(f"[dlq] warning: timed out before reading all of {topic} "
                  f"(partitions {sorted(remaining)} incomplete) — results below are partial")
        return messages
    finally:
        consumer.close()


def to_dlq_message(msg) -> DlqMessage:
    try:
        record = json.loads(msg.value())
    except ValueError:
        record = {"rawPayload": msg.value().decode(errors="replace"), "errorMessage": "unreadable DLQ record"}
    return DlqMessage(msg.topic(), msg.partition(), msg.offset(), record)


def cmd_run(args) -> None:
    with open(SCHEMA_PATH) as f:
        schema = json.load(f)
    validate = fastjsonschema.compile(schema)
    fixes = list(FIXES)

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": CONSUMER_GROUP,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS, "acks": "all"})
    delivery_errors = []

    def on_delivery(err, msg):
        if err is not None:
            delivery_errors.append(err)

    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    consumer.subscribe([DLQ_TOPIC])
    print(f"[dlq] replaying {DLQ_TOPIC} as group {CONSUMER_GROUP!r}, fixes={fixes}, max attempts={MAX_ATTEMPTS}")
    try:
        while running:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"[dlq] consumer error: {msg.error()}")
                continue

            m = to_dlq_message(msg)
            decision = decide_replay(m.record, fixes, schema, validate, MAX_ATTEMPTS)
            label = f"{m.position} txId={m.record.get('txId')}"

            if decision.action == "replay":
                applied = f" fixes={decision.applied}" if decision.applied else ""
                print(f"[replay] {label} attempt={decision.attempt}{applied}")
                key = (decision.payload.get("source_account") or {}).get("source_account_id")
                producer.produce(TRANSACTIONS_TOPIC, key=key.encode() if isinstance(key, str) else None,
                                 value=orjson.dumps(decision.payload),
                                 headers=[(ATTEMPT_HEADER, str(decision.attempt).encode())],
                                 on_delivery=on_delivery)
                if producer.flush(30) > 0 or delivery_errors:
                    sys.exit(f"[dlq] replay of {label} not acknowledged ({delivery_errors or 'timeout'}); "
                             f"exiting without committing")
            else:
                print(f"[drop]   {label} {decision.reason[:200]}")
                # ClickHouse is the only record of a drop (there is no parked topic), so it must land before commit
                try:
                    insert_parked([parked_record(m.record, decision.reason)])
                except Exception as e:
                    sys.exit(f"[dlq] drop of {label} not written to ClickHouse ({e}); exiting without committing")

            consumer.commit(message=msg, asynchronous=False)
    finally:
        consumer.close()


def select(args, topic: str) -> list[DlqMessage]:
    messages = [
        m for m in read_topic(topic)
        if matches(m.record, args.error_type, args.stage, args.tx_id, args.since, args.until)
    ]
    return messages[: args.limit] if args.limit else messages


def cmd_inspect(args) -> None:
    messages = select(args, args.topic)
    print(f"[dlq] {len(messages)} record(s) in {args.topic} match")
    if not messages:
        return

    by_type = Counter(m.record.get("errorType") or "?" for m in messages)
    print("\nerrorType            records")
    for error_type, count in by_type.most_common():
        print(f"  {error_type:<18} {count:>7}")

    by_message = Counter((m.record.get("errorType"), one_line(m.record.get("errorMessage"))[:110]) for m in messages)
    print("\ntop errorMessage")
    for (error_type, message), count in by_message.most_common(10):
        print(f"  {count:>6}  {error_type:<16}  {message}")

    print(f"\nsample (first {min(args.sample, len(messages))})")
    for m in messages[: args.sample]:
        r = m.record
        print(f"  {m.position}  {r.get('failedAt')}  {r.get('stage')}/{r.get('errorType')}  "
              f"txId={r.get('txId')}  attempt={r.get('attempt')}  "
              f"source={r.get('sourceTopic')}:{r.get('partition')}:{r.get('offset')}")
        print(f"      error:   {one_line(r.get('errorMessage'))[:160]}")
        print(f"      payload: {one_line(r.get('rawPayload'))[:160]}")


def one_line(text) -> str:
    return " ".join((text or "").split())


def time_arg(value: str):
    parsed = parse_time(value)
    if parsed is None:
        raise argparse.ArgumentTypeError(f"not an ISO-8601 time: {value!r}")
    return parsed


def add_filters(parser) -> None:
    parser.add_argument("--error-type", choices=ERROR_TYPES)
    parser.add_argument("--stage", choices=["DESERIALIZE", "PROCESS"])
    parser.add_argument("--tx-id")
    parser.add_argument("--since", type=time_arg, help="failedAt >= this (ISO-8601, UTC if no offset)")
    parser.add_argument("--until", type=time_arg, help="failedAt < this")
    parser.add_argument("--limit", type=int, help="show at most N matching records")


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help=f"replay {DLQ_TOPIC} continuously; drop records that fail {MAX_ATTEMPTS} replays")
    run.set_defaults(func=cmd_run)

    inspect = sub.add_parser("inspect", help="summarize DLQ records (read-only)")
    inspect.add_argument("--topic", default=DLQ_TOPIC, choices=DLQ_TOPICS)
    inspect.add_argument("--sample", type=int, default=5, help="records to print in full")
    add_filters(inspect)
    inspect.set_defaults(func=cmd_inspect)

    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
