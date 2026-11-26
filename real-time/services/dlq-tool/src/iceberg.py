"""Appends dropped ("parked") records to the Iceberg table fraud.dlq_records (the DLQ dashboard), with pyiceberg.

GlueCatalog + S3, region from AWS_REGION, credentials from the instance role. One commit per drop: drops are rare,
and the caller commits the Kafka offset only once the append is committed.
"""
from functools import cache

import pyarrow as pa
from pyiceberg.catalog import load_catalog

from src.config import AWS_REGION, GLUE_DATABASE, PARKED_TOPIC
from src.replayer import parse_time


def to_row(record: dict) -> dict:
    return {
        "dlq_topic":     PARKED_TOPIC,
        "source_topic":  record.get("sourceTopic") or "",
        "partition":     int(record.get("partition") or 0),
        "offset":        int(record.get("offset") or 0),
        "stage":         record.get("stage") or "",
        "error_type":    record.get("errorType") or "",
        "error_message": record.get("errorMessage") or "",
        "tx_id":         record.get("txId"),
        "attempt":       int(record.get("attempt") or 0),
        "raw_payload":   record.get("rawPayload") or "",
        "failed_at":     parse_time(record.get("failedAt")),
    }


@cache
def dlq_table():
    catalog = load_catalog("glue", type="glue", **{"glue.region": AWS_REGION, "s3.region": AWS_REGION})
    return catalog.load_table(f"{GLUE_DATABASE}.dlq_records")


def insert_parked(records: list) -> None:
    if not records:
        return
    table = dlq_table()
    table.append(pa.Table.from_pylist([to_row(r) for r in records], schema=table.schema().as_arrow()))
