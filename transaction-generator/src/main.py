import argparse
import queue
import random
import sys
import threading
import time

from src.generator.engine import generate
from src.generator.pool import Pool
from src.infra.clickhouse import get_client, insert_raw_transactions
from src.infra.lake import read_accounts
from src.infra.fresh_run import start_fresh_run
from src.infra.kafka import create_producer, send_rule, send_transaction, to_payload
from src.settings import (
    KAFKA_BOOTSTRAP_SERVERS, MAX_THROUGHPUT, MIN_THROUGHPUT, QUEUE_BUFFER_TICKS, RULES, SEED, TPS_CONTROL_PATH,
    WARMUP_TICKS,
)

GROUND_TRUTH_MAX_ROWS = 100_000
GROUND_TRUTH_MAX_WAIT = 1.0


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


def stdin_tps_worker(tps_ref: list) -> None:
    for line in sys.stdin:
        if line.strip():
            set_tps(tps_ref, line.strip())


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


# Queues (is_warmup, batch); the first `warmup` ticks come before START_DATE and are not part of the run.
def generator_worker(tps_ref: list, pool: Pool, warmup: int, out: queue.Queue, stop: threading.Event) -> None:
    for i, batch in enumerate(generate(tps_ref, pool, first_tick=-warmup)):
        if stop.is_set():
            return
        out.put((i < warmup, batch))


def ground_truth_worker(client, txs: queue.Queue, stop: threading.Event) -> None:
    batch, last_flush = [], time.monotonic()
    while not (stop.is_set() and txs.empty() and not batch):
        try:
            batch.extend(txs.get(timeout=0.2))
        except queue.Empty:
            pass
        if len(batch) >= GROUND_TRUTH_MAX_ROWS or (batch and time.monotonic() - last_flush >= GROUND_TRUTH_MAX_WAIT):
            insert_raw_transactions(client, batch)
            batch, last_flush = [], time.monotonic()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--tps", type=int, help="fixed normal tx per tick (default: hourly throughput curve)")
    parser.add_argument("--ticks", type=int, help="stop after this many ticks (60 ticks = 1 simulated day)")
    parser.add_argument("--warmup", type=int, default=WARMUP_TICKS,
                        help=f"warmup ticks before the run, not written to ClickHouse (default {WARMUP_TICKS}, 0 = none)")
    args = parser.parse_args()

    random.seed(SEED)
    tps_ref = [args.tps]

    ch_client = get_client()
    accounts = read_accounts()
    if not accounts:
        sys.exit("[pool] seed/accounts.parquet not found — run `python -m src.generator.pool` first")
    pool = Pool(accounts)
    print(f"[pool] loaded {len(accounts):,} accounts")

    start_fresh_run(ch_client)

    producer = create_producer(KAFKA_BOOTSTRAP_SERVERS)
    for rule in RULES:
        send_rule(producer, rule)
    producer.flush()
    print(f"[rules] published {len(RULES)} rules")
    time.sleep(2)  # let rules reach Flink's broadcast state before the first transaction

    ticks = queue.Queue(maxsize=QUEUE_BUFFER_TICKS)
    ground_truth = queue.Queue()
    stop = threading.Event()
    gt_client = get_client()
    gt_thread = threading.Thread(target=ground_truth_worker, args=(gt_client, ground_truth, stop), daemon=True)
    for thread in (
        threading.Thread(target=generator_worker, args=(tps_ref, pool, args.warmup, ticks, stop),
                         daemon=True),
        gt_thread,
        threading.Thread(target=stdin_tps_worker, args=(tps_ref,), daemon=True),
        threading.Thread(target=file_tps_worker, args=(tps_ref, stop), daemon=True),
    ):
        thread.start()
    print(f"[tps] {describe(tps_ref[0])} — type a TPS or 'auto' + Enter (or write it to {TPS_CONTROL_PATH})")

    total = total_fraud = sent_ticks = 0
    try:
        while args.ticks is None or sent_ticks < args.ticks:
            deadline = time.monotonic() + 1.0
            try:
                warmup, batch = ticks.get(timeout=1.0)
            except queue.Empty:
                warmup, batch = False, []
            for tx in batch:
                tx["produced_at"] = send_transaction(producer, to_payload(tx), warmup=warmup)
            if warmup:
                print(f"[warmup] sent={len(batch):>5}  sim={batch[-1]['event_timestamp']}  (not recorded)")
            else:
                if batch:
                    ground_truth.put(batch)
                    sent_ticks += 1
                n_fraud = sum(tx["is_fraud"] for tx in batch)
                total += len(batch)
                total_fraud += n_fraud
                sim_time = batch[-1]["event_timestamp"] if batch else "-"
                print(f"[sent] normal={len(batch) - n_fraud:>5}  fraud={n_fraud:>3}  total={total:,}  "
                      f"total_fraud={total_fraud:,}  sim={sim_time}  queue={ticks.qsize()}")

            remaining = deadline - time.monotonic()
            if remaining > 0:
                time.sleep(remaining)
            else:
                print(f"[WARN] tick overran its 1s budget by {-remaining:.2f}s")
    except KeyboardInterrupt:
        print("\n[interrupted]")
    finally:
        stop.set()
        gt_thread.join(timeout=10)
        producer.flush()
        gt_client.close()
        ch_client.close()
        print(f"[done] total={total:,}  total_fraud={total_fraud:,}")


if __name__ == "__main__":
    main()
