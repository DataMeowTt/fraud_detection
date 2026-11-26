from src.infra.clickhouse import get_client

JOINED = """
    FROM fraud_detection.raw_transactions AS g
    JOIN fraud_detection.decision_transactions AS t ON g.tx_id = t.tx_id
"""


def print_overall(client) -> None:
    missed, caught, false_alarms, total_fraud, total_normal = client.query(f"""
        SELECT countIf(g.is_fraud AND t.decision = 'APPROVED'),
               countIf(g.is_fraud AND t.decision IN ('BLOCK', 'ALERT')),
               countIf(NOT g.is_fraud AND t.decision IN ('BLOCK', 'ALERT')),
               countIf(g.is_fraud),
               countIf(NOT g.is_fraud)
        {JOINED}
    """).result_rows[0]
    detection_rate = caught / total_fraud if total_fraud else 0.0
    false_positive_rate = false_alarms / total_normal if total_normal else 0.0

    print(f"[eval] fraud missed   (is_fraud & APPROVED)       : {missed:>8,}")
    print(f"[eval] fraud caught   (is_fraud & BLOCK/ALERT)    : {caught:>8,}")
    print(f"[eval] false alarms   (normal & BLOCK/ALERT)      : {false_alarms:>8,}")
    print(f"[eval] total fraud / total normal                 : {total_fraud:>8,} / {total_normal:,}")
    print(f"[eval] detection rate                             : {detection_rate * 100:6.2f}%")
    print(f"[eval] false positive rate                        : {false_positive_rate * 100:6.2f}%")


def print_by_pattern(client) -> None:
    rows = client.query(f"""
        SELECT g.fraud_pattern,
               count(),
               countIf(t.decision IN ('BLOCK', 'ALERT')),
               groupUniqArrayIf(multiIf(t.rule_hit IS NOT NULL, t.rule_hit, t.cep_pattern IS NOT NULL, t.cep_pattern, 'ML'),
                                t.decision IN ('BLOCK', 'ALERT'))
        {JOINED}
        WHERE g.is_fraud
        GROUP BY g.fraud_pattern
        ORDER BY g.fraud_pattern
    """).result_rows
    print("\n[eval] detection by fraud_pattern")
    for pattern, total, caught, caught_by in rows:
        rate = caught / total if total else 0.0
        print(f"[eval]   {pattern:<20} {caught:>7,} / {total:>7,}  ({rate * 100:6.2f}%)  by {', '.join(sorted(caught_by))}")


if __name__ == "__main__":
    client = get_client()
    try:
        print_overall(client)
        print_by_pattern(client)
    finally:
        client.close()
