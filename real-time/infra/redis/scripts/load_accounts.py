"""Load the ML account profile from s3://$S3_BUCKET/seed/accounts.parquet into Redis (the ML layer's feature store).

    account:<account_id>  (hash)  persona, familiar_account (comma-separated ids), avg_amount_24h / 7d / 30d
    accounts:meta         (hash)  loaded_at, count

A full reload: old account:* keys are deleted first. Credentials: the instance role.
"""
import io
import os
import sys
import time
from datetime import datetime, timezone

import boto3
import pyarrow.parquet as pq
import redis

KEY = "seed/accounts.parquet"
BATCH = 1000


def main() -> None:
    bucket = os.environ["S3_BUCKET"]
    r = redis.Redis(host=os.getenv("REDIS_HOST", "redis"), port=int(os.getenv("REDIS_PORT", "6379")))
    print("[Redis Init] Waiting for Redis...")
    while True:
        try:
            r.ping()
            break
        except redis.ConnectionError:
            time.sleep(1)

    s3 = boto3.client("s3", region_name=os.getenv("AWS_REGION"))
    try:
        body = s3.get_object(Bucket=bucket, Key=KEY)["Body"].read()
    except s3.exceptions.NoSuchKey:
        print(f"[Redis Init] s3://{bucket}/{KEY} not found: seed the pool (transaction-generator:")
        print("             python -m src.generator.pool), then: docker compose run --rm redis-init")
        return
    accounts = pq.read_table(io.BytesIO(body), columns=[
        "account_id", "persona", "familiar_account", "avg_amount_24h", "avg_amount_7d", "avg_amount_30d",
    ]).to_pylist()

    print("[Redis Init] Deleting old account:* keys...")
    old = list(r.scan_iter("account:*", count=BATCH))
    for i in range(0, len(old), BATCH):
        r.delete(*old[i:i + BATCH])

    print(f"[Redis Init] Loading {len(accounts):,} accounts...")
    pipe = r.pipeline(transaction=False)
    for i, a in enumerate(accounts, 1):
        pipe.hset(f"account:{a['account_id']}", mapping={
            "persona": a["persona"],
            "familiar_account": ",".join(a["familiar_account"] or []),
            "avg_amount_24h": a["avg_amount_24h"],
            "avg_amount_7d": a["avg_amount_7d"],
            "avg_amount_30d": a["avg_amount_30d"],
        })
        if i % BATCH == 0:
            pipe.execute()
    pipe.execute()

    loaded = sum(1 for _ in r.scan_iter("account:*", count=BATCH))
    r.hset("accounts:meta", mapping={
        "loaded_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "count": loaded})
    print(f"[Redis Init] Done: {loaded:,} account profiles in Redis")
    if loaded != len(accounts):
        sys.exit(f"[Redis Init] expected {len(accounts)}")


if __name__ == "__main__":
    main()
