"""Rule editor: add / edit / delete the Flink rule layer's rules (one condition on one transaction column each).

Every change is published to rules-updates at once (Flink keeps the enabled rules in its broadcast state and drops a
rule_id that arrives with enabled=false), and the next generator run publishes this rule set instead of the defaults.
The set lives in this process only: a restart of the API (or of the node) goes back to the generator's defaults.
"""
import copy
import threading
from typing import Literal

import orjson
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from routes.generator import gen  # also puts the generator's src/ on sys.path
from src.infra.kafka import create_producer, send_rule

router = APIRouter(prefix="/api/rule-editor")

PUBLISH_TIMEOUT_S = 5

# Columns RuleEvaluator.fieldValue can read (schemas/rule-schema.json), with what the editor offers for each.
# number: compares `threshold`; text / boolean: EQ / NEQ on `value`, ignoring case.
FIELDS = [
    {"key": "amount", "group": "Transaction", "type": "number", "unit": "VND", "ops": ["GT", "GTE"],
     "help": "Transaction amount in VND."},
    {"key": "txn_type", "group": "Transaction", "type": "text",
     "options": ["TRANSFER", "PAYMENT", "WITHDRAWAL", "TOPUP", "BILL_PAY"]},
    {"key": "channel", "group": "Transaction", "type": "text", "options": ["MOBILE", "IB", "ATM", "POS", "QR"]},
    {"key": "counterparty_type", "group": "Transaction", "type": "text", "options": ["P2P", "P2M", "ME2ME"]},
    {"key": "ip_prefix", "group": "Transaction", "type": "text", "placeholder": "14.232.208",
     "help": "First 3 octets of the client IP."},
    {"key": "is_new_device", "group": "Transaction", "type": "boolean"},
    {"key": "is_jailbroken", "group": "Transaction", "type": "boolean"},
    {"key": "source_account.source_account_id", "group": "Source account", "type": "text", "placeholder": "ACC_00001",
     "help": "Sender, e.g. ACC_00001 (pool ACC_00000 … ACC_19999)."},
    {"key": "source_account.card_type", "group": "Source account", "type": "text", "options": ["Debit", "Credit"]},
    {"key": "target_account.target_account_id", "group": "Target account", "type": "text", "placeholder": "ACC_90000",
     "help": "Receiver, e.g. a mule ACC_90000."},
    {"key": "target_account.merchant_id", "group": "Target account", "type": "text", "placeholder": "MER_99000",
     "help": "Merchant of a P2M payment."},
    {"key": "target_account.mcc", "group": "Target account", "type": "text",
     "options": ["5411", "5812", "5999", "5541", "4814", "4900", "7995", "5944"],
     "labels": {"5411": "Grocery", "5812": "Restaurant", "5999": "Retail", "5541": "Fuel", "4814": "Telecom",
                "4900": "Utilities", "7995": "Gambling", "5944": "Jewelry"},
     "help": "Merchant category (P2M only)."},
    {"key": "behavior.session_duration", "group": "Behaviour", "type": "number", "unit": "s",
     "help": "Seconds the session lasted before this transaction."},
    {"key": "behavior.failed_login_count", "group": "Behaviour", "type": "number", "help": "Failed logins in the session."},
    {"key": "behavior.failed_pin_count", "group": "Behaviour", "type": "number", "help": "Failed PIN attempts in the session."},
]
FIELD = {f["key"]: f for f in FIELDS}
TYPE_OPS = {"number": ["GT", "GTE", "LT", "LTE", "EQ", "NEQ"], "text": ["EQ", "NEQ"], "boolean": ["EQ"]}


def ops_for(field: dict) -> list[str]:
    return [op for op in TYPE_OPS[field["type"]] if op in field.get("ops", TYPE_OPS[field["type"]])]


for f in FIELDS:
    f["ops"] = ops_for(f)


class Rule(BaseModel):
    rule_id: str = Field(pattern=r"^[A-Z0-9_]{3,48}$")
    field: str
    operator: Literal["GT", "GTE", "LT", "LTE", "EQ", "NEQ"]
    threshold: float | None = None
    value: str | None = None
    action: Literal["ALERT", "BLOCK"]
    enabled: bool = True


lock = threading.Lock()
rules: list[dict] = copy.deepcopy(gen.DEFAULT_RULES)
producer = None


def rules_for_run() -> list[dict]:
    """The rule set the next generator run publishes (routes/generator.py passes it as GEN_RULES)."""
    with lock:
        return copy.deepcopy(rules)


def checked(rule: Rule, replacing: str | None) -> dict:
    """The rule as published (threshold for a number column, value otherwise), or 400 with what is wrong."""
    field = FIELD.get(rule.field)
    if not field:
        raise HTTPException(400, f"unknown column {rule.field}")
    if rule.operator not in field["ops"]:
        raise HTTPException(400, f"operator {rule.operator} is not allowed on {rule.field}")
    if any(r["rule_id"] == rule.rule_id for r in rules if r["rule_id"] != replacing):
        raise HTTPException(409, f"rule {rule.rule_id} already exists")
    # number and boolean columns take one rule each (a disabled one counts); text columns take any number
    if field["type"] != "text":
        taken = next((r for r in rules if r["field"] == rule.field and r["rule_id"] != replacing), None)
        if taken:
            raise HTTPException(409, f"{rule.field} already has rule {taken['rule_id']}: edit that rule instead")

    out = {"rule_id": rule.rule_id, "field": rule.field, "operator": rule.operator}
    if field["type"] == "number":
        if rule.threshold is None:
            raise HTTPException(400, "a number column needs a threshold")
        out["threshold"] = rule.threshold
    else:
        value = (rule.value or "").strip()
        if field["type"] == "boolean":
            value = value.lower()
            if value not in ("true", "false"):
                raise HTTPException(400, "a boolean column takes true or false")
        elif not value:
            raise HTTPException(400, "a text column needs a value")
        elif "options" in field and value not in field["options"]:
            raise HTTPException(400, f"{rule.field} takes one of {', '.join(field['options'])}")
        out["value"] = value
    out["action"] = rule.action
    out["enabled"] = rule.enabled
    return out


def publish(rule: dict) -> dict:
    """Sends the rule to rules-updates; an unreachable Kafka leaves the change in the editor, reported as unpublished."""
    global producer
    try:
        if producer is None:
            producer = create_producer(gen.KAFKA_BOOTSTRAP_SERVERS)
        send_rule(producer, rule)
        left = producer.flush(PUBLISH_TIMEOUT_S)
        if left:
            producer.purge()
            return {"published": False, "error": f"Kafka ({gen.KAFKA_BOOTSTRAP_SERVERS}) did not acknowledge the message"}
    except Exception as e:  # BufferError, KafkaException, bad config
        return {"published": False, "error": str(e)[:200]}
    return {"published": True, "error": None}


def answer(rule: dict, result: dict) -> dict:
    return {"rules": copy.deepcopy(rules), "message": orjson.dumps(rule).decode(), **result}


@router.get("")
def list_rules():
    with lock:
        return {"rules": copy.deepcopy(rules), "fields": FIELDS}


@router.post("")
def add_rule(rule: Rule):
    with lock:
        out = checked(rule, None)
        rules.append(out)
        return answer(out, publish(out))


@router.put("/{rule_id}")
def update_rule(rule_id: str, rule: Rule):
    with lock:
        index = next((i for i, r in enumerate(rules) if r["rule_id"] == rule_id), None)
        if index is None:
            raise HTTPException(404, f"no rule {rule_id}")
        if rule.rule_id != rule_id:
            raise HTTPException(400, "rule_id cannot change: it is the rule's key in Flink")
        out = checked(rule, rule_id)
        rules[index] = out
        return answer(out, publish(out))


@router.delete("/{rule_id}")
def delete_rule(rule_id: str):
    with lock:
        index = next((i for i, r in enumerate(rules) if r["rule_id"] == rule_id), None)
        if index is None:
            raise HTTPException(404, f"no rule {rule_id}")
        removed = {**rules.pop(index), "enabled": False}  # Flink drops a rule_id that arrives disabled
        return answer(removed, publish(removed))


@router.post("/reset")
def reset_rules():
    """Back to the generator's defaults: the rules that are not defaults are removed from Flink, the defaults re-sent."""
    global rules
    with lock:
        default_ids = {r["rule_id"] for r in gen.DEFAULT_RULES}
        outgoing = [{**r, "enabled": False} for r in rules if r["rule_id"] not in default_ids]
        rules = copy.deepcopy(gen.DEFAULT_RULES)
        results = [publish(r) for r in outgoing + rules]
        failed = next((r for r in results if not r["published"]), None)
        return {"rules": copy.deepcopy(rules), "message": f"{len(results)} messages", **(failed or results[-1])}
