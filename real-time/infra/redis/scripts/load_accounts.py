"""Load the ML account profile from s3://$S3_BUCKET/seed/accounts.parquet into Redis (the ML layer's feature store).

    account:<account_id>  (hash)  persona, familiar_account (comma-separated ids), avg_amount_24h / 7d / 30d, and for
                                  the dashboard's transaction detail: kyc_level, kyc_status, account_age, home_lat,
                                  home_lon, home_ip_prefix ("" for null)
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
    seed = pq.ParquetFile(io.BytesIO(body))
    expected = seed.metadata.num_rows

    print("[Redis Init] Deleting old account:* keys...")
    old = []
    for key in r.scan_iter("account:*", count=BATCH):
        old.append(key)
        if len(old) == BATCH:
            r.delete(*old)
            old = []
    if old:
        r.delete(*old)

    # the seed has 3M accounts (benchmark pool): read and send it a batch at a time
    print(f"[Redis Init] Loading {expected:,} accounts...")
    started = time.monotonic()
    columns = ["account_id", "persona", "familiar_account", "avg_amount_24h", "avg_amount_7d", "avg_amount_30d",
               "kyc_level", "kyc_status", "account_age", "home_lat", "home_lon", "home_ip_prefix"]
    for batch in seed.iter_batches(batch_size=BATCH * 10, columns=columns):
        pipe = r.pipeline(transaction=False)
        for a in batch.to_pylist():
            pipe.hset(f"account:{a['account_id']}", mapping={
                "persona": a["persona"],
                "familiar_account": ",".join(a["familiar_account"] or []),
                "avg_amount_24h": a["avg_amount_24h"],
                "avg_amount_7d": a["avg_amount_7d"],
                "avg_amount_30d": a["avg_amount_30d"],
                **{k: "" if a[k] is None else a[k]
                   for k in ("kyc_level", "kyc_status", "account_age", "home_lat", "home_lon", "home_ip_prefix")},
            })
        pipe.execute()

    loaded = sum(1 for _ in r.scan_iter("account:*", count=BATCH * 10))
    r.hset("accounts:meta", mapping={
        "loaded_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "count": loaded})
    print(f"[Redis Init] Done: {loaded:,} account profiles in Redis in {time.monotonic() - started:.0f}s")
    if loaded != expected:
        sys.exit(f"[Redis Init] expected {expected}")


if __name__ == "__main__":
    main()
