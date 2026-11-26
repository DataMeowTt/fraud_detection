import json

import fastjsonschema
import pytest

from src.config import MAX_ATTEMPTS, SCHEMA_PATH
from src.fixes import FIXES
from src.replayer import decide_replay, matches, parse_time, parked_record

with open(SCHEMA_PATH) as f:
    SCHEMA = json.load(f)
VALIDATE = fastjsonschema.compile(SCHEMA)

VALID = {
    "tx_id": "tx_0123456789abcdef0123456789abcdef",
    "event_timestamp": "2026-01-01T14:00:00.000Z",
    "produced_at": "2026-11-02T08:12:50.469251Z",
    "amount": 499000,
    "txn_type": "PAYMENT",
    "channel": "POS",
    "source_account": {"source_account_id": "ACC_00001", "card_type": "Debit"},
    "counterparty_type": "P2M",
    "target_account": {"target_account_id": "ACC_00002",
                       "merchant_id": "MER_00002", "mcc": "5411"},
    "is_new_device": False,
    "is_jailbroken": False,
    "gps_lat": 21.0285,
    "gps_lon": 105.8542,
    "ip_prefix": "14.232.208",
    "behavior": {"session_duration": 42.5, "failed_login_count": 0, "failed_pin_count": 0},
}


def dlq_record(payload, attempt=0, error_type="SCHEMA_VIOLATION", source_topic="transactions"):
    raw = payload if isinstance(payload, str) else json.dumps(payload)
    return {"sourceTopic": source_topic, "partition": 0, "offset": 7, "rawPayload": raw, "stage": "DESERIALIZE",
            "errorType": error_type, "errorMessage": "boom", "txId": "tx_x", "attempt": attempt,
            "failedAt": "2026-11-02T09:00:00.000Z"}


def fix(name, payload):
    return FIXES[name](json.loads(json.dumps(payload)), SCHEMA)


@pytest.mark.parametrize("raw, expected", [
    ("acc_123", "ACC_00123"),
    ("acc123", "ACC_00123"),
    ("ACC2_00123", "ACC_00123"),
    ("bl_acc_7", "BL_ACC_00007"),
    ("ACC_00001", "ACC_00001"),
    ("someone", "someone"),
])
def test_normalize_account_ids(raw, expected):
    payload = {**VALID, "source_account": {**VALID["source_account"], "source_account_id": raw}}
    assert fix("normalize_account_ids", payload)["source_account"]["source_account_id"] == expected


def test_round_amount_handles_fractions_and_numeric_strings():
    assert fix("round_amount", {**VALID, "amount": 499000.7})["amount"] == 499001
    assert fix("round_amount", {**VALID, "amount": "1000"})["amount"] == 1000
    assert fix("round_amount", {**VALID, "amount": "abc"})["amount"] == "abc"


@pytest.mark.parametrize("raw", ["2026-01-01 14:00:00", "2026-01-01T21:00:00+07:00", "2026-01-01T14:00:00.000123Z"])
def test_normalize_timestamp(raw):
    assert fix("normalize_timestamp", {**VALID, "event_timestamp": raw})["event_timestamp"] == \
        "2026-01-01T14:00:00.000Z"


def test_drop_unknown_fields_strips_every_level():
    payload = {**VALID, "extra": 1, "behavior": {**VALID["behavior"], "imei": "x"}}
    fixed = fix("drop_unknown_fields", payload)
    assert "extra" not in fixed and "imei" not in fixed["behavior"]
    VALIDATE(fixed)


def test_fixes_are_noops_on_a_valid_payload():
    for name in FIXES:
        assert fix(name, VALID) == VALID, name


def test_replay_after_fix_bumps_attempt_and_restamps_produced_at():
    record = dlq_record({**VALID, "source_account": {**VALID["source_account"], "source_account_id": "acc_1"}}, attempt=1)
    decision = decide_replay(record, ["normalize_account_ids"], SCHEMA, VALIDATE, MAX_ATTEMPTS)

    assert decision.action == "replay"
    assert decision.attempt == 2
    assert decision.applied == ["normalize_account_ids"]
    assert decision.payload["source_account"]["source_account_id"] == "ACC_00001"
    assert decision.payload["produced_at"] != VALID["produced_at"]


def test_still_invalid_when_no_fix_helps_and_nothing_is_sent():
    decision = decide_replay(dlq_record({**VALID, "channel": "FAX"}), ["normalize_account_ids"],
                             SCHEMA, VALIDATE, MAX_ATTEMPTS)
    assert decision.action == "still_invalid"
    assert "channel" in decision.reason


def test_park_once_max_attempts_reached():
    decision = decide_replay(dlq_record(VALID, attempt=MAX_ATTEMPTS), [], SCHEMA, VALIDATE, MAX_ATTEMPTS)
    assert decision.action == "park"


def test_unparseable_payload_is_never_replayed():
    decision = decide_replay(dlq_record('{"tx_id": ', error_type="INVALID_JSON"), [], SCHEMA, VALIDATE, MAX_ATTEMPTS)
    assert decision.action == "still_invalid"


def test_rule_dlq_records_are_skipped():
    decision = decide_replay(dlq_record(VALID, source_topic="rules-updates"), [], SCHEMA, VALIDATE, MAX_ATTEMPTS)
    assert decision.action == "skip"


def test_matches_filters():
    record = dlq_record(VALID)
    assert matches(record, error_type="SCHEMA_VIOLATION", stage="DESERIALIZE", tx_id="tx_x")
    assert not matches(record, error_type="INVALID_JSON")
    assert matches(record, since=parse_time("2026-11-02T08:00:00Z"), until=parse_time("2026-11-02T10:00:00Z"))
    assert not matches(record, since=parse_time("2026-11-02T09:30:00Z"))


def test_parked_record_keeps_original_and_prefixes_reason():
    parked = parked_record(dlq_record(VALID), "unfixable")
    assert parked["errorMessage"] == "[parked: unfixable] boom"
    assert parked["rawPayload"] == json.dumps(VALID)
