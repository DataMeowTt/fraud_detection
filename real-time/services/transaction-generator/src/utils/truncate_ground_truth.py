from src.utils.clickhouse import get_client


def truncate_ground_truth(client) -> None:
    client.command("TRUNCATE TABLE fraud_detection.ground_true_transactions")


if __name__ == "__main__":
    client = get_client()
    try:
        truncate_ground_truth(client)
        print("[ClickHouse] Truncated fraud_detection.ground_true_transactions")
    finally:
        client.close()
