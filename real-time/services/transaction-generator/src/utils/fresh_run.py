"""
Wipes the previous run before a new one starts.

Every run restarts the simulated clock at START_DATE, so data and Flink state from an earlier run
would overlap the new one on the event-time axis (and the old watermark would make new events late).
A run therefore starts from: no running Flink job, empty Kafka topics, empty result tables in
ClickHouse, and a freshly submitted job with empty state. The account pool and blacklist are kept.
"""
import json
import os
import time
import urllib.request

from confluent_kafka.admin import AdminClient, NewTopic

from src.config.settings import KAFKA_BOOTSTRAP_SERVERS

FLINK_URL = os.getenv("FLINK_URL", "http://localhost:8081")
FLINK_JOB_NAME = "DecisionAggregatorJob"
FLINK_JAR_PREFIX = "decision-aggregator"

# same layout as infra/kafka/scripts/create-topics.sh
TOPICS = {
    "transactions": 10,
    "rules-updates": 1,
    "transactions-dlq": 1,
    "rules-updates-dlq": 1,
}
REPLICATION = 3
TOPIC_CONFIG = {"min.insync.replicas": "2"}

RESULT_TABLES = ["transactions", "ground_true_transactions", "dlq_records"]


def flink(path: str, method: str = "GET", body: dict | None = None) -> dict:
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(f"{FLINK_URL}{path}", data=data, method=method,
                                     headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=10) as response:
        raw = response.read()
    return json.loads(raw) if raw else {}


def wait_for(condition, what: str, timeout_s: float) -> None:
    deadline = time.monotonic() + timeout_s
    while not condition():
        if time.monotonic() > deadline:
            raise RuntimeError(f"timed out after {timeout_s:.0f}s waiting for {what}")
        time.sleep(0.5)


def cancel_jobs() -> None:
    jobs = [j for j in flink("/jobs/overview")["jobs"]
            if j["name"] == FLINK_JOB_NAME and j["state"] in ("RUNNING", "CREATED", "RESTARTING", "INITIALIZING")]
    for job in jobs:
        flink(f"/jobs/{job['jid']}?mode=cancel", method="PATCH")
    for job in jobs:
        wait_for(lambda: flink(f"/jobs/{job['jid']}")["state"] in ("CANCELED", "FAILED", "FINISHED"),
                 f"Flink job {job['jid']} to cancel", 60)
    print(f"[reset] cancelled {len(jobs)} Flink job(s)")


def recreate_topics() -> None:
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    existing = set(admin.list_topics(timeout=10).topics)
    to_delete = [t for t in TOPICS if t in existing]
    if to_delete:
        for future in admin.delete_topics(to_delete, operation_timeout=30).values():
            future.result()
        wait_for(lambda: not set(to_delete) & set(admin.list_topics(timeout=10).topics),
                 "Kafka topics to be deleted", 60)

    new_topics = [NewTopic(t, num_partitions=p, replication_factor=REPLICATION, config=TOPIC_CONFIG)
                  for t, p in TOPICS.items()]
    # deletion is asynchronous on the brokers: retry while a topic is still marked for deletion
    deadline = time.monotonic() + 60
    pending = new_topics
    while pending:
        failed = []
        for topic, future in admin.create_topics(pending, operation_timeout=30).items():
            try:
                future.result()
            except Exception as e:
                if time.monotonic() > deadline:
                    raise RuntimeError(f"could not recreate topic {topic}: {e}") from e
                failed.append(next(t for t in pending if t.topic == topic))
        pending = failed
        if pending:
            time.sleep(1)
    print(f"[reset] recreated Kafka topics: {', '.join(TOPICS)}")


def truncate_results(ch_client) -> None:
    for table in RESULT_TABLES:
        ch_client.command(f"TRUNCATE TABLE IF EXISTS fraud_detection.{table}")
    print(f"[reset] truncated ClickHouse tables: {', '.join(RESULT_TABLES)}")


def submit_job() -> None:
    jars = [j for j in flink("/jars")["files"] if j["name"].startswith(FLINK_JAR_PREFIX)]
    if not jars:
        raise RuntimeError(f"no {FLINK_JAR_PREFIX} jar uploaded to Flink at {FLINK_URL} — run `make up` first")
    jar = max(jars, key=lambda j: j["uploaded"])
    job_id = flink(f"/jars/{jar['id']}/run", method="POST", body={})["jobid"]

    def all_running():
        job = flink(f"/jobs/{job_id}")
        return job["state"] == "RUNNING" and all(v["status"] == "RUNNING" for v in job["vertices"])

    wait_for(all_running, f"Flink job {job_id} to be RUNNING", 120)
    print(f"[reset] submitted {FLINK_JOB_NAME} ({job_id}) from {jar['name']} with empty state")


def start_fresh_run(ch_client) -> None:
    cancel_jobs()
    recreate_topics()
    truncate_results(ch_client)
    submit_job()
