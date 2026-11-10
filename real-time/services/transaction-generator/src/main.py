import argparse
import queue
import random
import sys
import threading
import time

from src.config.settings import (
    DEFAULT_RULES, KAFKA_BOOTSTRAP_SERVERS, QUEUE_BUFFER_SECONDS, START_DATE, TPS,
    TPS_CONTROL_PATH, WINDOWS,
)
from src.generator.engine import generate
from src.producer import create_producer, prepare, send, send_rule
from src.utils.clickhouse import get_client, insert_ground_truth_batch, read_accounts, read_blacklist
from src.utils.fresh_run import start_fresh_run

flush_ground_truth = 100_000
wait_time = 1.0


def generator_worker(tps_ref, accounts, out_queue, stop_event):
    for window_batch in generate(tps_ref, START_DATE, WINDOWS, accounts):
        if stop_event.is_set():
            return
        out_queue.put([(*prepare(tx), tx) for tx in window_batch])


def set_tps(tps_ref, raw: str) -> None:
    try:
        new_tps = int(raw)
    except ValueError:
        print(f"[tps] invalid input {raw!r} — type a positive integer")
        return
    if new_tps <= 0:
        print("[tps] TPS must be > 0")
        return
    if new_tps == tps_ref[0]:
        return
    old_tps, tps_ref[0] = tps_ref[0], new_tps
    print(f"[tps] {old_tps} -> {new_tps} (applies after the ~{QUEUE_BUFFER_SECONDS} already-buffered windows)")


def tps_control_worker(tps_ref):
    for line in sys.stdin:
        line = line.strip()
        if line:
            set_tps(tps_ref, line)


def tps_file_worker(tps_ref, stop_event):
    # non-interactive control for benchmarks: docker exec <container> sh -c "echo 2000 > /tmp/tps_control"
    last_raw = None
    while not stop_event.is_set():
        try:
            with open(TPS_CONTROL_PATH) as f:
                raw = f.read().strip()
            if raw and raw != last_raw:
                last_raw = raw
                set_tps(tps_ref, raw)
        except FileNotFoundError:
            pass
        time.sleep(1)


def ground_truth_writer(ch_client, ch_queue, stop_event):
    batch = []
    last_flush = time.monotonic()
    while True:
        try:
            batch.extend(ch_queue.get(timeout=0.2))  # one item = one window's tx list
        except queue.Empty:
            pass

        now = time.monotonic()
        should_flush = len(batch) >= flush_ground_truth or (
            batch and now - last_flush >= wait_time
        )
        if should_flush:
            insert_ground_truth_batch(ch_client, batch)
            batch = []
            last_flush = now

        if stop_event.is_set() and ch_queue.empty() and not batch:
            return


def blacklist_rule(account_id: str) -> dict:
    return {
        "rule_id":   f"BLACKLIST_{account_id}",
        "field":     "target_account_id",
        "operator":  "EQ",
        "value":     account_id,
        "threshold": 0,
        "action":    "BLOCK",
        "enabled":   True,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--tps", type=int, default=TPS)
    args = parser.parse_args()

    tps_ref = [args.tps]
    random.seed(42)

    ch_client = get_client()
    accounts = read_accounts(ch_client)
    blacklist = read_blacklist(ch_client)
    print(f"[ClickHouse] Loaded {len(accounts):,} accounts, {len(blacklist):,} blacklisted")

    # the simulated clock restarts at START_DATE, so the previous run's data and Flink state must go
    start_fresh_run(ch_client)

    producer = create_producer(KAFKA_BOOTSTRAP_SERVERS)

    # rules must reach Flink's broadcast state before the first transaction does
    rules = DEFAULT_RULES + [blacklist_rule(acc_id) for acc_id in blacklist]
    for rule in rules:
        send_rule(producer, rule)
    producer.flush()
    print(f"[rules] published {len(rules)} rules")
    time.sleep(2)

    out_queue = queue.Queue(maxsize=QUEUE_BUFFER_SECONDS)
    ch_queue = queue.Queue()
    stop_event = threading.Event()

    gen_thread = threading.Thread(
        target=generator_worker,
        args=(tps_ref, accounts, out_queue, stop_event),
        daemon=True,
    )
    gen_thread.start()

    gt_client = get_client()
    gt_thread = threading.Thread(
        target=ground_truth_writer,
        args=(gt_client, ch_queue, stop_event),
        daemon=True,
    )
    gt_thread.start()

    threading.Thread(target=tps_control_worker, args=(tps_ref,), daemon=True).start()
    threading.Thread(target=tps_file_worker, args=(tps_ref, stop_event), daemon=True).start()
    print(f"[tps] running at {tps_ref[0]} — type a new value + Enter (or write it to {TPS_CONTROL_PATH}) to change it live")

    total = 0
    total_fraud = 0
    try:
        while True:
            window_start = time.monotonic()
            deadline = window_start + 1.0

            try:
                batch = out_queue.get(timeout=1.0)
            except queue.Empty:
                batch = []
            n_fraud = 0
            for key, payload, tx in batch:
                tx["produced_at"] = send(producer, key, payload)
                n_fraud += tx.get("is_fraud", False)
            if batch:
                ch_queue.put([tx for _, _, tx in batch])
            total += len(batch)
            total_fraud += n_fraud

            print(f"[sent] this_window={len(batch):>5}  fraud={n_fraud:>3}  total={total:,}  "
                  f"total_fraud={total_fraud:,}  queue={out_queue.qsize()}")

            remaining = deadline - time.monotonic()
            if remaining > 0:
                time.sleep(remaining)
            else:
                print(f"[WARN] window overran its 1s budget by {-remaining:.2f}s")
    except KeyboardInterrupt:
        print("\n[Interrupted]")
    finally:
        stop_event.set()
        gt_thread.join(timeout=10)
        producer.flush()
        gt_client.close()
        ch_client.close()
        print(f"[Done] total={total:,}  total_fraud={total_fraud:,}")


if __name__ == "__main__":
    main()
