"""Starts / stops the transaction generator (transaction-generator/, `python -m src.main`) as a child process of this
API, so a run is launched from the dashboard instead of a terminal. One run at a time; the run's parameters reach the
generator through its GEN_* environment variables (transaction-generator/src/settings.py) and CLI flags, the live TPS
through its stdin. Progress is read from its stdout. Restarting the API kills a running generator.
"""
import functools
import json
import os
import re
import signal
import subprocess
import sys
import tarfile
import tempfile
import threading
import urllib.request
from collections import deque
from typing import Literal
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

import boto3
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from athena import jsonable, query, ts
from cache import ttl_cache
from sim_window import RUN_GAP
from sim_window import clock as run_clock
from sql import DECISIONS, DLQ

# Where transaction-generator lives (the folder holding src/): next to dashboard/ in the repo, /app/generator in the image
GENERATOR_DIR = os.getenv("GENERATOR_DIR") or str(Path(__file__).resolve().parents[3] / "transaction-generator")
# Python with the generator's requirements installed (the API's own in the image)
GENERATOR_PYTHON = os.getenv("GENERATOR_PYTHON", sys.executable)

sys.path.insert(0, GENERATOR_DIR)
from src import settings as gen  # noqa: E402  the generator's defaults; settings.py only reads the environment
from src.generator import bad_messages  # noqa: E402  DLQ demo cases

STOP_TIMEOUT_S = 30  # SIGINT lets the generator flush Kafka; killed if it is still alive after this
LOG_LINES = 200

SENT = re.compile(r"\[sent\] normal=\s*(\d+)\s+fraud=\s*(\d+)\s+total=([\d,]+)\s+total_fraud=([\d,]+)\s+sim=(\S+)"
                  r"(?:.*?gen=(\d+)ms\s+send=(\d+)ms)?")
BAD_SENT = re.compile(r"\[bad\] sent (\w+) (tx_[0-9a-f]{32})")
TX_ID = r"tx_[0-9a-f]{32}"
DLQ_MARGIN = timedelta(minutes=5)  # failed_at / produced_at of an injected message are after the run started

router = APIRouter(prefix="/api/generator")


# Speed of the simulated clock (GEN_TICKS_PER_DAY) and the pool size that goes with it, plus the form's presets.
# Benchmark 6h: 1 simulated day = 6 real hours; 3M accounts keep ~11 tx per account per simulated day, as in the demo.
SPEEDS = {
    "demo": {"label": "Demo", "ticks_per_day": 60, "active_accounts": 20_000,
             "min_tps": gen.MIN_THROUGHPUT, "max_tps": gen.MAX_THROUGHPUT, "warmup": 10, "days": None},
    "benchmark_6h": {"label": "Benchmark 6h", "ticks_per_day": 21_600, "active_accounts": 3_000_000,
                     "min_tps": 120, "max_tps": 3_000, "warmup": 120, "days": 1},
}


class RunParams(BaseModel):
    speed: Literal["demo", "benchmark_6h"] = "demo"
    start_date: date | None = Field(None, description="Simulated start (local midnight); default: earliest free date")
    min_tps: int = Field(gen.MIN_THROUGHPUT, ge=1, le=20_000)
    max_tps: int = Field(gen.MAX_THROUGHPUT, ge=1, le=20_000)
    fixed_tps: int | None = Field(None, ge=1, le=20_000, description="Fixed normal tx per tick instead of the curve")
    fraud_scale: float = Field(1.0, ge=0, le=20, description="Multiplier of the hourly fraud ratio curve")
    days: float | None = Field(None, gt=0, le=30, description="Simulated days to run; none = until stopped")
    warmup: int = Field(gen.WARMUP_TICKS, ge=0, le=600)
    seed: int = gen.SEED
    auto_batch: bool = Field(True, description="Benchmark only: when it finishes, run the batch and email the outcome")


class TpsChange(BaseModel):
    tps: int | None = Field(None, ge=1, le=20_000, description="none = back to the hourly curve")


class Run:
    def __init__(self, params: RunParams, start: date, proc: subprocess.Popen):
        self.params = params
        self.start = start
        self.proc = proc
        self.state = "STARTING"  # STARTING, RESETTING, WARMUP, RUNNING, STOPPING, FINISHED, STOPPED, FAILED
        self.fixed_tps = params.fixed_tps
        self.started_at = datetime.now(timezone.utc)
        self.ended_at = None
        self.exit_code = None
        self.stop_requested = False
        self.ticks = self.total = self.total_fraud = self.last_normal = self.last_fraud = 0
        self.sim_time = None
        self.log = deque(maxlen=LOG_LINES)
        self.bad = []          # injected malformed messages the generator sent: {case, tx_id, sent_at}
        self.bad_queued = 0    # injected, not sent yet (the generator sends them with its next recorded tick)
        speed = SPEEDS[params.speed]
        self.ticks_per_day = speed["ticks_per_day"]
        self.total_ticks = max(1, round(params.days * self.ticks_per_day)) if params.days else None
        self.gen_ms = self.send_ms = None   # last tick: building it / producing it to Kafka
        self.overruns = 0                   # ticks that took more than their 1s budget
        self.batch = None                   # the batch a finished benchmark starts: see launch_batch

    @property
    def active(self) -> bool:
        return self.ended_at is None

    def read(self, line: str) -> None:
        self.log.append(line)
        if self.stop_requested:
            return
        if line.startswith("[reset]"):
            self.state = "RESETTING"
        elif line.startswith("[warmup]"):
            self.state = "WARMUP"
        elif m := SENT.match(line):
            self.state = "RUNNING"
            self.ticks += 1
            self.last_normal, self.last_fraud = int(m[1]), int(m[2])
            self.total, self.total_fraud = int(m[3].replace(",", "")), int(m[4].replace(",", ""))
            if m[5] != "-":
                self.sim_time = datetime.fromisoformat(m[5].replace("Z", "+00:00"))
            if m[6] is not None:
                self.gen_ms, self.send_ms = int(m[6]), int(m[7])
        elif line.startswith("[WARN] tick overran"):
            self.overruns += 1
        elif m := BAD_SENT.match(line):
            self.bad.append({"case": m[1], "tx_id": m[2], "sent_at": jsonable(datetime.now(timezone.utc))})
            self.bad_queued = max(0, self.bad_queued - 1)

    def finish(self, code: int) -> None:
        self.exit_code = code
        self.ended_at = datetime.now(timezone.utc)
        self.state = "STOPPED" if self.stop_requested else "FINISHED" if code == 0 else "FAILED"

    def as_dict(self) -> dict:
        sim_start = datetime.combine(self.start, time(), gen.LOCAL_TZ)
        return {
            "state": self.state,
            "active": self.active,
            "params": {**self.params.model_dump(mode="json"), "start_date": self.start.isoformat()},
            "fixed_tps": self.fixed_tps,
            "started_at": jsonable(self.started_at),
            "ended_at": jsonable(self.ended_at) if self.ended_at else None,
            "exit_code": self.exit_code,
            "ticks": self.ticks,
            "total": self.total,
            "total_fraud": self.total_fraud,
            "last_normal": self.last_normal,
            "last_fraud": self.last_fraud,
            "sim_start": jsonable(sim_start),
            "sim_time": jsonable(self.sim_time) if self.sim_time else None,
            "log": list(self.log),
            "bad_sent": len(self.bad),
            "bad_queued": self.bad_queued,
            "speed": self.params.speed,
            "ticks_per_day": self.ticks_per_day,
            "total_ticks": self.total_ticks,
            "gen_ms": self.gen_ms,
            "send_ms": self.send_ms,
            "overruns": self.overruns,
            "batch": self.batch,
        }


lock = threading.Lock()
current: Run | None = None


def follow(run: Run) -> None:
    for line in run.proc.stdout:
        with lock:
            run.read(line.rstrip())
    code = run.proc.wait()
    with lock:
        run.finish(code)
        benchmark = run.params.speed == "benchmark_6h"
        chain = benchmark and run.params.auto_batch and run.state == "FINISHED"
    if benchmark:  # finished or stopped: its metrics are worth keeping either way
        threading.Thread(target=snapshot_prometheus, args=(run,), daemon=True).start()
    if chain:
        launch_batch(run)


# ── A benchmark's Prometheus metrics live on the stack-node's disk, which goes when the node terminates: when it ends,
# snapshot the TSDB and upload it to s3://<bucket>/prometheus/<run start>.tar.gz (infra/scripts/prom-restore.sh loads
# it into the Prometheus of a later stack-node, for Grafana).
PROMETHEUS_URL = os.getenv("PROMETHEUS_URL", "http://prometheus:9090")
PROMETHEUS_DATA = Path("/prometheus-data")   # the prometheus-data volume, read-only (docker-compose.yml)
SNAPSHOT_DELAY_S = 30                         # a few more scrapes (every 5s) after the generator's last tick


def snapshot_prometheus(run: Run) -> None:
    threading.Event().wait(SNAPSHOT_DELAY_S)
    try:
        req = urllib.request.Request(f"{PROMETHEUS_URL}/api/v1/admin/tsdb/snapshot", method="POST")
        name = json.load(urllib.request.urlopen(req, timeout=120))["data"]["name"]
        key = f"prometheus/{run.started_at:%Y%m%dT%H%M%SZ}.tar.gz"
        with tempfile.NamedTemporaryFile(suffix=".tar.gz") as archive:
            with tarfile.open(archive.name, "w:gz") as tar:
                tar.add(PROMETHEUS_DATA / "snapshots" / name, arcname=".")
            boto3.client("s3", region_name=os.getenv("AWS_REGION", gen.AWS_REGION)).upload_file(
                archive.name, os.environ["S3_BUCKET"], key)
        message = f"[prometheus] metrics saved to s3://{os.environ['S3_BUCKET']}/{key} (infra/scripts/prom-restore.sh)"
    except Exception as e:  # no admin API, no permission, ...: the run itself is fine
        message = f"[prometheus] could not save the metrics: {str(e)[:200]}"
    with lock:
        run.log.append(message)


# ── A finished Benchmark 6h starts the batch for the day(s) it wrote (batch/deploy/run.sh), which emails the outcome
# (tag Notify=true) and powers off. Only a run that went to the end: a stopped or failed one doesn't.
PROJECT = os.getenv("PROJECT", "fraud-detection")
BATCH_DELAY_S = 180      # Flink commits to Iceberg at each checkpoint (60s): let the last rows land first
BATCH_TTL_HOURS = 4      # safety net; one batch day of ~35M tx takes ~1 h


def batch_days(run: Run) -> list[str]:
    """One batch day: the real day (Vietnam time) the run started; a run that crossed midnight extends it (BatchUntil)."""
    return [run.started_at.astimezone(gen.LOCAL_TZ).date().isoformat()]


def batch_until(run: Run) -> str:
    """End of the batch day's window: the run's end plus a margin (nothing after it is the run's)."""
    return (run.ended_at + timedelta(minutes=1)).replace(microsecond=0).isoformat()


def launch_batch(run: Run) -> None:
    days = batch_days(run)
    starts_at = datetime.now(timezone.utc) + timedelta(seconds=BATCH_DELAY_S)
    with lock:
        run.batch = {"state": "WAITING", "days": days, "at": jsonable(starts_at), "instance_id": None, "error": None}
    threading.Event().wait(BATCH_DELAY_S)
    try:
        ec2 = boto3.client("ec2", region_name=os.getenv("AWS_REGION", gen.AWS_REGION))
        running = ec2.describe_instances(Filters=[
            {"Name": "tag:Project", "Values": [PROJECT]}, {"Name": "tag:Role", "Values": ["batch"]},
            {"Name": "instance-state-name", "Values": ["pending", "running"]},
        ])["Reservations"]
        if running:
            busy = running[0]["Instances"][0]["InstanceId"]
            with lock:
                run.batch.update(state="SKIPPED", instance_id=busy, error=f"a batch-node is already running ({busy})")
            return
        tags = {"Name": f"{PROJECT}-batch", "Project": PROJECT, "Role": "batch", "TTLHours": str(BATCH_TTL_HOURS),
                "BatchDate": days[0], "BatchUntil": batch_until(run), "Notify": "true", "Trigger": "benchmark"}
        instance = ec2.run_instances(
            LaunchTemplate={"LaunchTemplateName": f"{PROJECT}-batch", "Version": "$Latest"}, MinCount=1, MaxCount=1,
            InstanceMarketOptions={"MarketType": "spot", "SpotOptions": {
                "SpotInstanceType": "one-time", "InstanceInterruptionBehavior": "terminate"}},
            TagSpecifications=[{"ResourceType": "instance", "Tags": [{"Key": k, "Value": v} for k, v in tags.items()]}],
        )["Instances"][0]
        with lock:
            run.batch.update(state="LAUNCHED", instance_id=instance["InstanceId"], at=jsonable(datetime.now(timezone.utc)))
            run.log.append(f"[batch] started {instance['InstanceId']} for {', '.join(days)}: "
                           f"it emails the outcome and powers off")
    except Exception as e:  # no permission, no Spot capacity, ...: shown in the dashboard
        with lock:
            run.batch.update(state="FAILED", error=str(e)[:300])
            run.log.append(f"[batch] could not start the batch-node: {str(e)[:200]}")


def next_midnight(t: datetime) -> date:
    local = t.astimezone(gen.LOCAL_TZ)
    return local.date() if local.time() == time() else local.date() + timedelta(days=1)


# Runs must not share simulated time (no run_id: sim_window.current_run tells them apart by a gap), so a new run starts
# at least RUN_GAP after the latest simulated time in decision_transactions or of the last run started here (its
# last minute may not be committed to Iceberg yet). None = no earlier run known.
def earliest_start() -> date | None:
    ends = [current.sim_time] if current and current.sim_time else []
    try:
        sim_last = run_clock()["sim_last"]
    except Exception:  # catalog unreachable: only the run started by this API is known
        sim_last = None
    if sim_last:
        ends.append(sim_last)
    return next_midnight(max(ends) + RUN_GAP) if ends else None


def default_start(earliest: date | None) -> date:
    # the generator's own default (terminal runs) when it is later, so those never land inside a dashboard run either
    own = gen.next_sim_midnight(datetime.now(timezone.utc)).date()
    return max(own, earliest) if earliest else own


@router.get("/status")
def status():
    earliest = earliest_start()
    with lock:
        run = current.as_dict() if current else None
    return {
        "run": run,
        "earliest_start": earliest.isoformat() if earliest else None,
        "default_start": default_start(earliest).isoformat(),
        "defaults": {
            "min_tps": gen.MIN_THROUGHPUT,
            "max_tps": gen.MAX_THROUGHPUT,
            "warmup": gen.WARMUP_TICKS,
            "seed": gen.SEED,
            "ticks_per_day": gen.TICKS_PER_DAY,
            "hour_load": gen.HOUR_LOAD,
            "fraud_ratio_by_hour": gen.FRAUD_RATIO_BY_HOUR,
            "bad_cases": bad_messages.CASES,
        },
        "speeds": SPEEDS,
        "node_ends_at": node_ends_at(),
    }


# When the stack-node terminates itself (its TTLHours tag, counted from boot: see infra/terraform/user_data.sh.tftpl),
# so the form can warn before a benchmark that would outlive it. None off EC2.
@functools.cache
def node_ends_at() -> str | None:
    imds = "http://169.254.169.254/latest"
    try:
        token_req = urllib.request.Request(f"{imds}/api/token", method="PUT",
                                           headers={"X-aws-ec2-metadata-token-ttl-seconds": "60"})
        token = urllib.request.urlopen(token_req, timeout=0.5).read().decode()
        ttl_req = urllib.request.Request(f"{imds}/meta-data/tags/instance/TTLHours",
                                         headers={"X-aws-ec2-metadata-token": token})
        ttl_hours = float(urllib.request.urlopen(ttl_req, timeout=0.5).read().decode())
        with open("/proc/uptime") as f:
            booted = datetime.now(timezone.utc) - timedelta(seconds=float(f.read().split()[0]))
    except (OSError, ValueError):
        return None
    return jsonable(booted + timedelta(hours=ttl_hours))


@router.post("/start")
def start(params: RunParams):
    global current
    if params.fixed_tps is None and params.max_tps < params.min_tps:
        raise HTTPException(400, "max_tps must be >= min_tps")
    earliest = earliest_start()
    start_date = params.start_date or default_start(earliest)
    if earliest and start_date < earliest:
        raise HTTPException(400, f"start_date must be on or after {earliest.isoformat()}: earlier dates overlap the "
                                 f"previous run's simulated time")

    from routes import rule_editor  # imported here: rule_editor imports this module

    speed = SPEEDS[params.speed]
    cmd = [GENERATOR_PYTHON, "-u", "-m", "src.main", "--warmup", str(params.warmup)]
    if params.fixed_tps:
        cmd += ["--tps", str(params.fixed_tps)]
    if params.days:
        cmd += ["--ticks", str(max(1, round(params.days * speed["ticks_per_day"])))]
    env = {
        **os.environ,
        "GEN_TICKS_PER_DAY": str(speed["ticks_per_day"]),
        "GEN_ACTIVE_ACCOUNTS": str(speed["active_accounts"]),
        "GEN_START_DATE": start_date.isoformat(),
        "GEN_MIN_TPS": str(params.min_tps),
        "GEN_MAX_TPS": str(params.max_tps),
        "GEN_FRAUD_SCALE": str(params.fraud_scale),
        "GEN_SEED": str(params.seed),
        "GEN_RULES": json.dumps(rule_editor.rules_for_run()),
    }

    with lock:
        if current and current.active:
            raise HTTPException(409, "a generator run is already active")
        proc = subprocess.Popen(cmd, cwd=GENERATOR_DIR, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, text=True, bufsize=1)
        current = Run(params, start_date, proc)
        threading.Thread(target=follow, args=(current,), daemon=True).start()
        return current.as_dict()


@router.post("/stop")
def stop():
    with lock:
        if not current or not current.active:
            raise HTTPException(409, "no active generator run")
        run = current
        run.stop_requested = True
        run.state = "STOPPING"
        run.proc.send_signal(signal.SIGINT)

    def kill_if_alive():
        if run.proc.poll() is None:
            run.proc.kill()

    threading.Timer(STOP_TIMEOUT_S, kill_if_alive).start()
    return {"state": run.state}


@router.post("/tps")
def tps(change: TpsChange):
    with lock:
        if not current or not current.active:
            raise HTTPException(409, "no active generator run")
        try:
            current.proc.stdin.write(f"{change.tps or 'auto'}\n")
            current.proc.stdin.flush()
        except (BrokenPipeError, ValueError):
            raise HTTPException(409, "the generator is not accepting input")
        current.fixed_tps = change.tps
        return {"fixed_tps": current.fixed_tps}


class BadInject(BaseModel):
    case: str = Field(description="One of the generator's bad_messages.CASES")


# DLQ demo: queue one malformed message; the generator sends it with its next recorded tick
@router.post("/bad")
def inject_bad(body: BadInject):
    if body.case not in bad_messages.CASES:
        raise HTTPException(400, f"case must be one of {', '.join(bad_messages.CASES)}")
    with lock:
        if not current or not current.active or current.stop_requested:
            raise HTTPException(409, "no active generator run")
        try:
            current.proc.stdin.write(f"bad {body.case}\n")
            current.proc.stdin.flush()
        except (BrokenPipeError, ValueError):
            raise HTTPException(409, "the generator is not accepting input")
        current.bad_queued += 1
        return {"bad_queued": current.bad_queued}


# What became of each injected message, from the tables (so up to a Flink checkpoint, ~60s, behind):
# its Flink failures (one fraud.dlq_records row per attempt), dlq-tool's drop (dlq_topic transactions-dlq-parked)
# or its decision after a successful replay. tx_id is read from raw_payload: a truncated message has no parsed tx_id.
@router.get("/bad")
def bad_outcomes():
    with lock:
        sent = list(current.bad) if current else []
        started = current.started_at if current else None
    if not sent:
        return {"messages": []}
    found = trace(tuple(m["tx_id"] for m in sent), started)
    return {"messages": [{**m, **found.get(m["tx_id"], EMPTY_TRACE)} for m in reversed(sent)]}


EMPTY_TRACE = {"failures": [], "dropped": None, "recovered": False, "outcome": "SENT"}


@ttl_cache
def trace(tx_ids: tuple, started: datetime) -> dict:
    ids = ", ".join(f"'{t}'" for t in tx_ids if re.fullmatch(TX_ID, t))
    since = ts(started - DLQ_MARGIN)
    rows = query(f"""
        SELECT regexp_extract(raw_payload, '{TX_ID}') AS tx_id, dlq_topic, error_type, attempt, error_message
        FROM {DLQ}
        WHERE failed_at >= {since} AND regexp_extract(raw_payload, '{TX_ID}') IN ({ids})
    """)
    decided = {r["tx_id"] for r in query(f"""
        SELECT tx_id FROM {DECISIONS} t WHERE t.produced_at >= {since} AND t.tx_id IN ({ids})
    """)}

    out = {}
    for tx_id in tx_ids:
        mine = [r for r in rows if r["tx_id"] == tx_id]
        failures = sorted(({"attempt": r["attempt"], "error_type": r["error_type"]}
                           for r in mine if r["dlq_topic"] == "transactions-dlq"), key=lambda f: f["attempt"])
        parked = next((r for r in mine if r["dlq_topic"] != "transactions-dlq"), None)
        dropped = None
        if parked:
            m = re.match(r"\[parked: ([^\]]+)\]", parked["error_message"] or "")
            dropped = m[1] if m else "dropped"
        recovered = tx_id in decided
        outcome = "RECOVERED" if recovered else "DROPPED" if dropped else "IN_DLQ" if failures else "SENT"
        out[tx_id] = {"failures": failures, "dropped": dropped, "recovered": recovered, "outcome": outcome}
    return out
