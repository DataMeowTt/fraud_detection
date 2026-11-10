import json
import os

import fastjsonschema

SCHEMA_PATH = os.getenv("TRANSACTION_SCHEMA_PATH", "/app/schemas/transaction-schema.json")

# compiled once: ~12x faster than jsonschema.Draft7Validator, which matters since every tx is validated in the send loop
with open(SCHEMA_PATH) as f:
    validate_transaction = fastjsonschema.compile(json.load(f))
