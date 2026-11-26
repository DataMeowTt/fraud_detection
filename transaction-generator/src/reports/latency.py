"""Decision latency of one run, from Athena.

Main figure: decided_at - kafka_at (broker append -> decision), both stamped on the stack-node. produced_at comes from
the laptop's clock and adds the network path to Kafka, so produced_at -> decision is shown second.

    python -m src.reports.latency --start <sim start> [--end <sim end>]
"""
from src.infra.athena import parse_window, query, window_parser

KAFKA_MS = "date_diff('millisecond', kafka_at, decided_at)"
E2E_MS = "date_diff('millisecond', produced_at, decided_at)"

RUN = """
    FROM decision_transactions
    WHERE event_time BETWEEN %(sim_start)s AND %(sim_end)s
      AND produced_at BETWEEN %(real_start)s AND %(real_end)s
"""


def print_summary(window: dict) -> None:
    for label, expr in (("kafka_at -> decided_at", KAFKA_MS), ("produced_at -> decided_at", E2E_MS)):
        n, avg, pct, worst = query(f"""
            SELECT count({expr}), avg({expr}), approx_percentile({expr}, ARRAY[0.5, 0.9, 0.95, 0.99]), max({expr})
            {RUN}
        """, window)[0]
        print(f"\n[latency] {label}  ({n:,} decisions)")
        if not n:
            continue
        print(f"[latency] avg = {avg:.2f} ms")
        for name, value in zip(("p50", "p90", "p95", "p99"), pct):
            print(f"[latency] {name} = {value:.0f} ms")
        print(f"[latency] max = {worst:.0f} ms")


def print_slowest(window: dict, limit: int = 20) -> None:
    rows = query(f"""
        SELECT source_account_id, decision, kafka_at, decided_at, {KAFKA_MS} AS latency_ms
        {RUN} AND kafka_at IS NOT NULL
        ORDER BY latency_ms DESC
        LIMIT {limit}
    """, window)
    cols, widths = ["source_account_id", "decision", "kafka_at", "decided_at", "latency_ms"], [17, 10, 32, 32, 10]
    header = " | ".join(f"{c:>{w}}" for c, w in zip(cols, widths))
    print(f"\n[slowest decisions]\n{header}\n{'-' * len(header)}")
    for row in rows:
        print(" | ".join(f"{str(v):>{w}}" for v, w in zip(row, widths)))


if __name__ == "__main__":
    run = parse_window(window_parser(__doc__))
    print_summary(run)
    print_slowest(run)
