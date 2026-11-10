import json
from dataclasses import dataclass, field
from datetime import datetime, timezone

from src.config import TRANSACTIONS_TOPIC
from src.fixes import FIXES


@dataclass
class DlqMessage:
    topic: str
    partition: int
    offset: int
    record: dict

    @property
    def position(self) -> str:
        return f"{self.topic}:{self.partition}:{self.offset}"


@dataclass
class Decision:
    action: str
    reason: str = ""
    payload: dict | None = None
    attempt: int = 0
    applied: list = field(default_factory=list)


def matches(record: dict, error_type=None, stage=None, tx_id=None, since=None, until=None) -> bool:
    if error_type and record.get("errorType") != error_type:
        return False
    if stage and record.get("stage") != stage:
        return False
    if tx_id and record.get("txId") != tx_id:
        return False
    if since or until:
        failed_at = parse_time(record.get("failedAt"))
        if failed_at is None:
            return False
        if since and failed_at < since:
            return False
        if until and failed_at >= until:
            return False
    return True


def parse_time(value):
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def decide_replay(record: dict, fix_names: list, schema: dict, validate, max_attempts: int) -> Decision:
    if record.get("sourceTopic") != TRANSACTIONS_TOPIC:
        return Decision("skip", f"not a transaction (source topic {record.get('sourceTopic')!r})")

    attempt = int(record.get("attempt") or 0)
    if attempt >= max_attempts:
        return Decision("park", f"still failing after {attempt} replays")

    try:
        payload = json.loads(record.get("rawPayload") or "")
    except ValueError:
        return Decision("still_invalid", "rawPayload is not valid JSON — park it")
    if not isinstance(payload, dict):
        return Decision("still_invalid", "rawPayload is not a JSON object — park it")

    applied = []
    for name in fix_names:
        before = json.dumps(payload, sort_keys=True)
        payload = FIXES[name](payload, schema)
        if json.dumps(payload, sort_keys=True) != before:
            applied.append(name)

    payload["produced_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    try:
        validate(payload)
    except Exception as e:
        return Decision("still_invalid", str(e), payload=payload, applied=applied)

    return Decision("replay", payload=payload, attempt=attempt + 1, applied=applied)


def parked_record(record: dict, reason: str) -> dict:
    parked = dict(record)
    parked["errorMessage"] = f"[parked: {reason}] {record.get('errorMessage') or ''}".strip()
    parked["failedAt"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    return parked
