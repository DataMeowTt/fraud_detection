"""Copies parked records into fraud_detection.dlq_records (the DLQ dashboard), over ClickHouse's HTTP API."""
import json
import urllib.parse
import urllib.request

from src.config import CLICKHOUSE_URL, PARKED_TOPIC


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
        "failed_at":     record.get("failedAt"),
    }


def insert_parked(records: list) -> None:
    if not records:
        return
    query = urllib.parse.urlencode({
        "query": "INSERT INTO fraud_detection.dlq_records FORMAT JSONEachRow",
        "date_time_input_format": "best_effort",
    })
    body = "\n".join(json.dumps(to_row(r)) for r in records).encode()
    with urllib.request.urlopen(urllib.request.Request(f"{CLICKHOUSE_URL}/?{query}", data=body), timeout=10):
        pass
