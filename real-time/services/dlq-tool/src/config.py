import os
from pathlib import Path

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
AWS_REGION              = os.getenv("AWS_REGION", "ap-southeast-1")
GLUE_DATABASE           = os.getenv("GLUE_DATABASE", "fraud")
SCHEMA_PATH = os.getenv("TRANSACTION_SCHEMA_PATH") or str(
    Path(__file__).resolve().parents[3] / "schemas" / "transaction-schema.json")

TRANSACTIONS_TOPIC = "transactions"
DLQ_TOPIC          = "transactions-dlq"
DLQ_TOPICS         = [DLQ_TOPIC, "rules-updates-dlq"]
# no longer a Kafka topic: only the dlq_topic label of given-up records in fraud.dlq_records
PARKED_TOPIC       = "transactions-dlq-parked"

# committed offsets of this group are how `run` remembers what it already handled
CONSUMER_GROUP = os.getenv("DLQ_TOOL_GROUP_ID", "dlq-tool")

# must match DlqRecord.ATTEMPT_HEADER in flink-jobs/common
ATTEMPT_HEADER = "x-dlq-attempt"
# a record that already failed this many replays is dropped instead of replayed again
MAX_ATTEMPTS   = 3
