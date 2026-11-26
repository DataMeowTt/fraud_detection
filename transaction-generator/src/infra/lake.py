# Account pool on S3: s3://<bucket>/seed/accounts.parquet (what the generator and the Redis loader read) and the
# Iceberg table fraud.accounts (for Athena). Credentials: AWS_PROFILE on the laptop.
import io

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

from src.settings import AWS_REGION, GLUE_DATABASE, S3_BUCKET

ACCOUNTS_KEY = "seed/accounts.parquet"

# same columns, types and nullability as fraud.accounts (infra/iceberg/create_tables.py)
ACCOUNTS_SCHEMA = pa.schema([
    pa.field("account_id", pa.string(), nullable=False),
    pa.field("avg_amount_24h", pa.int64()),
    pa.field("avg_amount_7d", pa.int64()),
    pa.field("avg_amount_30d", pa.int64()),
    pa.field("home_lat", pa.float64()),
    pa.field("home_lon", pa.float64()),
    pa.field("home_ip_prefix", pa.string()),
    pa.field("account_age", pa.int64()),
    pa.field("persona", pa.string()),
    pa.field("kyc_level", pa.string()),
    pa.field("kyc_status", pa.string()),
    pa.field("familiar_account", pa.list_(pa.field("element", pa.string(), nullable=False))),
])


def write_accounts(accounts: list[dict]) -> None:
    table = pa.Table.from_pylist(accounts, schema=ACCOUNTS_SCHEMA)

    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="zstd")
    boto3.client("s3", region_name=AWS_REGION).put_object(
        Bucket=S3_BUCKET, Key=ACCOUNTS_KEY, Body=buffer.getvalue())
    print(f"[pool] wrote s3://{S3_BUCKET}/{ACCOUNTS_KEY}")

    from pyiceberg.catalog import load_catalog  # only needed when seeding

    catalog = load_catalog("glue", type="glue", **{"glue.region": AWS_REGION, "s3.region": AWS_REGION})
    catalog.load_table(f"{GLUE_DATABASE}.accounts").overwrite(table)
    print(f"[pool] overwrote Iceberg table {GLUE_DATABASE}.accounts")


def read_accounts() -> list[dict]:
    s3 = boto3.client("s3", region_name=AWS_REGION)
    try:
        body = s3.get_object(Bucket=S3_BUCKET, Key=ACCOUNTS_KEY)["Body"].read()
    except s3.exceptions.NoSuchKey:
        return []
    return pq.read_table(io.BytesIO(body)).sort_by("account_id").to_pylist()
