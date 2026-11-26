"""Detection quality of one run, from Athena: ground truth (raw_transactions) joined with the decisions.

    python -m src.reports.fraud_eval --start <sim start> [--end <sim end>]
"""
from src.infra.athena import parse_window, query, window_parser

# both tables filtered on their own time columns, so Athena only reads the run's hour partitions
JOINED = """
    FROM raw_transactions AS g
    JOIN decision_transactions AS t ON g.tx_id = t.tx_id
    WHERE g.event_timestamp BETWEEN %(sim_start)s AND %(sim_end)s
      AND g.produced_at BETWEEN %(real_start)s AND %(real_end)s
      AND t.event_time BETWEEN %(sim_start)s AND %(sim_end)s
      AND t.produced_at BETWEEN %(real_start)s AND %(real_end)s
"""


def print_overall(window: dict) -> None:
    missed, caught, false_alarms, total_fraud, total_normal = query(f"""
        SELECT count_if(g.is_fraud AND t.decision = 'APPROVED'),
               count_if(g.is_fraud AND t.decision IN ('BLOCK', 'ALERT')),
               count_if(NOT g.is_fraud AND t.decision IN ('BLOCK', 'ALERT')),
               count_if(g.is_fraud),
               count_if(NOT g.is_fraud)
        {JOINED}
    """, window)[0]
    detection_rate = caught / total_fraud if total_fraud else 0.0
    false_positive_rate = false_alarms / total_normal if total_normal else 0.0

    print(f"[eval] fraud missed   (is_fraud & APPROVED)       : {missed:>8,}")
    print(f"[eval] fraud caught   (is_fraud & BLOCK/ALERT)    : {caught:>8,}")
    print(f"[eval] false alarms   (normal & BLOCK/ALERT)      : {false_alarms:>8,}")
    print(f"[eval] total fraud / total normal                 : {total_fraud:>8,} / {total_normal:,}")
    print(f"[eval] detection rate                             : {detection_rate * 100:6.2f}%")
    print(f"[eval] false positive rate                        : {false_positive_rate * 100:6.2f}%")


def print_by_pattern(window: dict) -> None:
    rows = query(f"""
        SELECT g.fraud_pattern,
               count(*),
               count_if(t.decision IN ('BLOCK', 'ALERT')),
               array_agg(DISTINCT CASE WHEN t.rule_hit IS NOT NULL THEN t.rule_hit
                                       WHEN t.cep_pattern IS NOT NULL THEN t.cep_pattern
                                       ELSE 'ML' END)
                   FILTER (WHERE t.decision IN ('BLOCK', 'ALERT'))
        {JOINED}
          AND g.is_fraud
        GROUP BY g.fraud_pattern
        ORDER BY g.fraud_pattern
    """, window)
    print("\n[eval] detection by fraud_pattern")
    for pattern, total, caught, caught_by in rows:
        rate = caught / total if total else 0.0
        print(f"[eval]   {pattern:<20} {caught:>7,} / {total:>7,}  ({rate * 100:6.2f}%)  by {', '.join(sorted(caught_by or []))}")


if __name__ == "__main__":
    run = parse_window(window_parser(__doc__))
    print_overall(run)
    print_by_pattern(run)
