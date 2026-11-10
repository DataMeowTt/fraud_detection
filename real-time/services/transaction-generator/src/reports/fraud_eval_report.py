from src.utils.clickhouse import get_client


def print_fraud_detection_eval(client) -> None:
    result = client.query("""
        SELECT
            countIf(g.is_fraud = true AND t.decision = 'APPROVED')              AS false_negative,
            countIf(g.is_fraud = true AND t.decision IN ('BLOCK', 'ALERT'))     AS true_positive,
            countIf(g.is_fraud = false AND t.decision IN ('BLOCK', 'ALERT'))    AS false_positive,
            countIf(g.is_fraud = true)                                          AS total_fraud,
            countIf(g.is_fraud = false)                                         AS total_normal
        FROM fraud_detection.ground_true_transactions AS g
        JOIN fraud_detection.transactions AS t
          ON g.tx_id = t.tx_id
    """)

    false_negative, true_positive, false_positive, total_fraud, total_normal = result.result_rows[0]
    detection_rate = true_positive / total_fraud if total_fraud > 0 else 0.0
    wrong_detection_rate = false_positive / total_normal if total_normal > 0 else 0.0

    print(f"[Eval] Fraud bị bỏ sót   (is_fraud=True & APPROVED)         : {false_negative:>6,}")
    print(f"[Eval] Fraud bị bắt đúng (is_fraud=True & BLOCK/ALERT)      : {true_positive:>6,}")
    print(f"[Eval] Giao dịch bị bắt sai                                 : {false_positive:>6,}")

    print(f"[Eval] Tổng fraud trong ground truth                        : {total_fraud:>6,}")
    print(f"[Eval] Tổng giao dịch bình thường                           : {total_normal:>6,}")

    print(f"[Eval] Detection rate (bắt được / tổng fraud)               : {detection_rate:.4f}  ({detection_rate*100:.2f}%)")
    print(f"[Eval] Wrong detection rate (bắt sai / tổng bình thường)   : {wrong_detection_rate:.4f}  ({wrong_detection_rate*100:.2f}%)")


def print_detection_by_pattern(client) -> None:
    result = client.query("""
        SELECT
            g.fraud_pattern,
            countIf(g.is_fraud = true)                                      AS fraud_txs,
            countIf(g.is_fraud = true AND t.decision IN ('BLOCK', 'ALERT')) AS caught,
            groupUniqArrayIf(multiIf(t.rule_hit IS NOT NULL, 'RULE', t.cep_pattern IS NOT NULL, t.cep_pattern, 'ML'),
                             t.decision IN ('BLOCK', 'ALERT'))              AS caught_by
        FROM fraud_detection.ground_true_transactions AS g
        JOIN fraud_detection.transactions AS t
          ON g.tx_id = t.tx_id
        WHERE g.is_fraud = true
        GROUP BY g.fraud_pattern
        ORDER BY g.fraud_pattern
    """)

    print("\n[Eval] Detection by fraud_pattern")
    for pattern, fraud_txs, caught, caught_by in result.result_rows:
        rate = caught / fraud_txs if fraud_txs > 0 else 0.0
        print(f"[Eval]   {pattern:<20} {caught:>6,} / {fraud_txs:>6,}  ({rate*100:6.2f}%)  by {', '.join(sorted(caught_by))}")


if __name__ == "__main__":
    client = get_client()
    try:
        print_fraud_detection_eval(client)
        print_detection_by_pattern(client)
    finally:
        client.close()
