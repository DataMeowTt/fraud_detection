import re
from datetime import datetime, timezone

ACCOUNT_ID = re.compile(r"^(bl_)?acc(?:\d*_)?(\d+)$", re.IGNORECASE)


def normalize_account_ids(payload: dict, schema: dict) -> dict:
    for parent, field in (("source_account", "source_account_id"), ("target_account", "target_account_id")):
        account = payload.get(parent)
        value = account.get(field) if isinstance(account, dict) else None
        if not isinstance(value, str):
            continue
        match = ACCOUNT_ID.match(value.strip())
        if match:
            prefix = "BL_" if match.group(1) else ""
            account[field] = f"{prefix}ACC_{int(match.group(2)):05d}"
    return payload


def round_amount(payload: dict, schema: dict) -> dict:
    amount = payload.get("amount")
    if isinstance(amount, str):
        try:
            amount = float(amount)
        except ValueError:
            return payload
    if isinstance(amount, (int, float)) and not isinstance(amount, bool):
        payload["amount"] = int(round(amount))
    return payload


def normalize_timestamp(payload: dict, schema: dict) -> dict:
    value = payload.get("event_timestamp")
    if not isinstance(value, str):
        return payload
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return payload
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    parsed = parsed.astimezone(timezone.utc)
    payload["event_timestamp"] = parsed.strftime("%Y-%m-%dT%H:%M:%S.") + f"{parsed.microsecond // 1000:03d}Z"
    return payload


def drop_unknown_fields(payload: dict, schema: dict) -> dict:
    return strip_to_schema(payload, schema)


def strip_to_schema(value, schema: dict):
    if not isinstance(value, dict) or schema.get("type") != "object":
        return value
    properties = schema.get("properties", {})
    if schema.get("additionalProperties") is False:
        value = {k: v for k, v in value.items() if k in properties}
    return {k: strip_to_schema(v, properties.get(k, {})) for k, v in value.items()}


FIXES = {
    "normalize_account_ids": normalize_account_ids,
    "round_amount":          round_amount,
    "normalize_timestamp":   normalize_timestamp,
    "drop_unknown_fields":   drop_unknown_fields,
}
