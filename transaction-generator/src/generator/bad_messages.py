"""Malformed messages for the DLQ demo, injected by hand (dashboard Inject button, or `bad <CASE>` on stdin).

Each one is a copy of a real transaction of the current tick with a new tx_id, broken in one way. They only go to
"transactions" (never to raw-transactions: they are not part of the ground truth). What happens next:

    OVERFLOW_AMOUNT   amount = 2^64 - 1: valid for the JSON schema (no maximum) but above the long of Flink's
                      Transaction (max 2^63 - 1) -> MAPPING_ERROR; dlq-tool replays it unchanged, it fails again, and
                      after 3 replays dlq-tool drops it ("still failing after 3 replays"). Not larger: dlq-tool
                      re-serializes with orjson, which refuses integers above 64 bits.
    AMOUNT_AS_STRING  amount = "<amount>.7" -> SCHEMA_VIOLATION; dlq-tool's round_amount fixes it -> replayed once,
                      Flink decides it (recovered)
    MISSING_FIELD     no "channel" -> SCHEMA_VIOLATION; no fix can add it -> dropped at once
    TRUNCATED_JSON    the JSON cut in half -> INVALID_JSON; not JSON -> dropped at once

tx_id is the first key of every message, so it survives the truncation and the dashboard can follow each message
through fraud.dlq_records by regexp_extract(raw_payload, 'tx_[0-9a-f]{32}').
"""
import json
import uuid

CASES = {
    "OVERFLOW_AMOUNT": "amount = 2^64 - 1",
    "AMOUNT_AS_STRING": 'amount = "<amount>.7"',
    "MISSING_FIELD": 'no "channel"',
    "TRUNCATED_JSON": "JSON cut in half",
}


def build(case: str, payload: dict) -> tuple[str, bytes]:
    """(tx_id, message bytes) for `case`, from a valid payload (already stamped with produced_at)."""
    tx_id = f"tx_{uuid.uuid4().hex}"
    bad = {"tx_id": tx_id, **{k: v for k, v in payload.items() if k != "tx_id"}}
    if case == "OVERFLOW_AMOUNT":
        bad["amount"] = 2 ** 64 - 1
    elif case == "AMOUNT_AS_STRING":
        bad["amount"] = f"{payload['amount']}.7"
    elif case == "MISSING_FIELD":
        bad.pop("channel", None)
    elif case != "TRUNCATED_JSON":
        raise ValueError(f"unknown case {case!r}")
    data = json.dumps(bad, separators=(",", ":")).encode()
    if case == "TRUNCATED_JSON":
        data = data[: len(data) // 2]
    return tx_id, data
