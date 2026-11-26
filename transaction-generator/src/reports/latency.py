from src.infra.clickhouse import get_client

LATENCY_MS = "dateDiff('millisecond', produced_at, decided_at)"


def print_summary(client) -> None:
    avg, p50, p90, p95, p99, worst = client.query(f"""
        SELECT avg({LATENCY_MS}), quantile(0.50)({LATENCY_MS}), quantile(0.90)({LATENCY_MS}),
               quantile(0.95)({LATENCY_MS}), quantile(0.99)({LATENCY_MS}), max({LATENCY_MS})
        FROM fraud_detection.decision_transactions
    """).result_rows[0]
    print(f"[latency] avg = {avg:.2f} ms")
    for name, value in (("p50", p50), ("p90", p90), ("p95", p95), ("p99", p99), ("max", worst)):
        print(f"[latency] {name} = {value:.0f} ms")


def print_slowest(client, limit: int = 20) -> None:
    rows = client.query(f"""
        SELECT source_account_id, decision, produced_at, decided_at, {LATENCY_MS} AS latency_ms
        FROM fraud_detection.decision_transactions
        ORDER BY latency_ms DESC
        LIMIT {limit}
    """).result_rows
    cols, widths = ["source_account_id", "decision", "produced_at", "decided_at", "latency_ms"], [17, 10, 26, 26, 10]
    header = " | ".join(f"{c:>{w}}" for c, w in zip(cols, widths))
    print(f"\n[slowest decisions]\n{header}\n{'-' * len(header)}")
    for row in rows:
        print(" | ".join(f"{str(v):>{w}}" for v, w in zip(row, widths)))


if __name__ == "__main__":
    client = get_client()
    try:
        print_summary(client)
        print_slowest(client)
    finally:
        client.close()
