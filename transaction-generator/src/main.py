import argparse
import gc
import itertools
import queue
import random
import sys
import threading
import time
from datetime import datetime, timezone

from src.generator import bad_messages
from src.generator.engine import generate
from src.generator.pool import Pool
from src.infra.fresh_run import start_fresh_run
from src.infra.kafka import (
    create_producer, send_bad_transaction, send_raw_transaction, send_rule, send_transaction, to_payload,
)
from src.infra.lake import read_accounts
from src.settings import (
    ACTIVE_ACCOUNTS, KAFKA_BOOTSTRAP_SERVERS, MAX_THROUGHPUT, MIN_THROUGHPUT, QUEUE_BUFFER_TICKS, RULES, SEED,
    START_DATE, TICKS_PER_DAY, TPS_CONTROL_PATH, WARMUP_TICKS,
)


def describe(tps) -> str:
    return f"fixed {tps}" if tps else f"hourly curve {MIN_THROUGHPUT}-{MAX_THROUGHPUT}"


# tps_ref[0] = None follows the hourly throughput curve; a number fixes the normal tx per tick (benchmarks).
def set_tps(tps_ref: list, raw: str) -> None:
    if raw.lower() == "auto":
        new_tps = None
    else:
        try:
            new_tps = int(raw)
        except ValueError:
            print(f"[tps] invalid input {raw!r} — type a positive integer or 'auto'")
            return
        if new_tps <= 0:
            print("[tps] TPS must be > 0")
            return
    if new_tps != tps_ref[0]:
        print(f"[tps] {describe(tps_ref[0])} -> {describe(new_tps)} "
              f"(applies after the ~{QUEUE_BUFFER_TICKS} already-buffered ticks)")
        tps_ref[0] = new_tps


# "bad <CASE>" queues a malformed message (bad_messages.py) for the next recorded tick
def queue_bad(bad_queue: queue.SimpleQueue, raw: str) -> None:
    case = raw.split(maxsplit=1)[1].strip().upper() if " " in raw else ""
    if case not in bad_messages.CASES:
        print(f"[bad] unknown case {case!r}: one of {', '.join(bad_messages.CASES)}")
        return
    bad_queue.put(case)
    print(f"[bad] queued {case} (sent with the next tick)")


# stdin: a TPS / 'auto', or "bad <CASE>"
def stdin_worker(tps_ref: list, bad_queue: queue.SimpleQueue) -> None:
    for line in sys.stdin:
        line = line.strip()
        if line.lower().startswith("bad"):
            queue_bad(bad_queue, line)
        elif line:
            set_tps(tps_ref, line)


# Non-interactive TPS control for benchmarks: docker exec <container> sh -c "echo 2000 > /tmp/tps_control"
def file_tps_worker(tps_ref: list, stop: threading.Event) -> None:
    last = None
    while not stop.is_set():
        try:
            with open(TPS_CONTROL_PATH) as f:
                raw = f.read().strip()
            if raw and raw != last:
                last = raw
                set_tps(tps_ref, raw)
        except FileNotFoundError:
            pass
        time.sleep(1)


# Queues (is_warmup, batch, ms spent generating it); the first `warmup` ticks come before START_DATE and are not part
# of the run.
def generator_worker(tps_ref: list, pool: Pool, warmup: int, out: queue.Queue, stop: threading.Event) -> None:
    batches = generate(tps_ref, pool, first_tick=-warmup)
    for i in itertools.count():
        started = time.perf_counter()
        batch = next(batches)
        gen_ms = (time.perf_counter() - started) * 1000
        if stop.is_set():
            return
        out.put((i < warmup, batch, gen_ms))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--tps", type=int, help="fixed normal tx per tick (default: hourly throughput curve)")
    stop_at = parser.add_mutually_exclusive_group()
    stop_at.add_argument("--days", type=float,
                         help=f"stop after this many simulated days ({TICKS_PER_DAY:,} ticks a day at this speed)")
    stop_at.add_argument("--ticks", type=int, help="stop after this many ticks")
    parser.add_argument("--warmup", type=int, default=WARMUP_TICKS,
                        help=f"warmup ticks before the run, not written to the tables (default {WARMUP_TICKS}, 0 = none)")
    args = parser.parse_args()
    if args.days:
        args.ticks = max(1, round(args.days * TICKS_PER_DAY))

    random.seed(SEED)
    tps_ref = [args.tps]

    accounts = read_accounts(ACTIVE_ACCOUNTS)
    if len(accounts) < ACTIVE_ACCOUNTS:
        sys.exit(f"[pool] seed/accounts.parquet has {len(accounts):,} accounts, {ACTIVE_ACCOUNTS:,} needed — "
                 f"run `python -m src.generator.pool` first")
    pool = Pool(accounts)
    # the pool lives as long as the run: keep its millions of objects out of the cyclic GC, whose full passes over
    # them stalled a tick by up to ~5s with 3M accounts (measured: avg 210 -> 90 ms per 3,000-tx tick)
    gc.collect()
    gc.freeze()
    print(f"[pool] loaded {len(accounts):,} accounts")

    start_fresh_run()
    print(f"[run] simulated start {START_DATE.isoformat()}, 1 tick = {86_400 // TICKS_PER_DAY:,} simulated seconds "
          f"({TICKS_PER_DAY:,} ticks a day)" + (f", {args.ticks:,} ticks" if args.ticks else ""))

    producer = create_producer(KAFKA_BOOTSTRAP_SERVERS)
    for rule in RULES:
        send_rule(producer, rule)
    producer.flush()
    print(f"[rules] published {len(RULES)} rules")
    time.sleep(2)  # let rules reach Flink's broadcast state before the first transaction

    ticks = queue.Queue(maxsize=QUEUE_BUFFER_TICKS)
    bad_queue = queue.SimpleQueue()
    stop = threading.Event()
    for thread in (
        threading.Thread(target=generator_worker, args=(tps_ref, pool, args.warmup, ticks, stop),
                         daemon=True),
        threading.Thread(target=stdin_worker, args=(tps_ref, bad_queue), daemon=True),
        threading.Thread(target=file_tps_worker, args=(tps_ref, stop), daemon=True),
    ):
        thread.start()
    print(f"[tps] {describe(tps_ref[0])} — type a TPS or 'auto' + Enter (or write it to {TPS_CONTROL_PATH}); "
          f"'bad <CASE>' injects a malformed message ({', '.join(bad_messages.CASES)})")

    total = total_fraud = sent_ticks = 0
    sim_end = None
    real_start = None  # wall clock of the first recorded tx: with a custom GEN_START_DATE it can't be derived from sim time
    try:
        while args.ticks is None or sent_ticks < args.ticks:
            deadline = time.monotonic() + 1.0
            try:
                warmup, batch, gen_ms = ticks.get(timeout=1.0)
            except queue.Empty:
                warmup, batch, gen_ms = False, [], 0.0
            send_started = time.perf_counter()
            if batch and not warmup and real_start is None:
                real_start = datetime.now(timezone.utc)
            payload = None
            for tx in batch:
                payload = to_payload(tx)
                send_transaction(producer, payload, warmup=warmup)
                if not warmup:
                    send_raw_transaction(producer, payload, tx)
            # injected malformed messages: built from this tick's last tx, recorded ticks only
            while payload and not warmup and not bad_queue.empty():
                case = bad_queue.get()
                tx_id, data = bad_messages.build(case, payload)
                send_bad_transaction(producer, payload["source_account"]["source_account_id"], data)
                print(f"[bad] sent {case} {tx_id} ({bad_messages.CASES[case]})")
            send_ms = (time.perf_counter() - send_started) * 1000
            if warmup:
                print(f"[warmup] sent={len(batch):>5}  sim={batch[-1]['event_timestamp']}  (not recorded)")
            else:
                if batch:
                    sent_ticks += 1
                    sim_end = batch[-1]["event_timestamp"]
                n_fraud = sum(tx["is_fraud"] for tx in batch)
                total += len(batch)
                total_fraud += n_fraud
                sim_time = batch[-1]["event_timestamp"] if batch else "-"
                # gen = building this tick (generator thread, ahead of time), send = producing it to Kafka here
                print(f"[sent] normal={len(batch) - n_fraud:>5}  fraud={n_fraud:>3}  total={total:,}  "
                      f"total_fraud={total_fraud:,}  sim={sim_time}  queue={ticks.qsize()}  "
                      f"gen={gen_ms:.0f}ms  send={send_ms:.0f}ms")

            remaining = deadline - time.monotonic()
            if remaining > 0:
                time.sleep(remaining)
            else:
                print(f"[WARN] tick overran its 1s budget by {-remaining:.2f}s")
    except KeyboardInterrupt:
        print("\n[interrupted]")
    finally:
        stop.set()
        producer.flush()
        print(f"[done] total={total:,}  total_fraud={total_fraud:,}")
        if sim_end:
            real_end = datetime.now(timezone.utc)
            window = (f"--start {START_DATE.astimezone(timezone.utc).isoformat()} --end {sim_end} "
                      f"--real-start {real_start.isoformat()} --real-end {real_end.isoformat()}")
            print(f"[done] simulated window: {window}")
            print(f"[done] reports (after Flink's next checkpoint, ~60s): python -m src.reports.latency {window}")
            print(f"                                                   python -m src.reports.fraud_eval {window}")


if __name__ == "__main__":
    main()
