# Account pool on S3: s3://<bucket>/seed/accounts.parquet (what the generator and the Redis loader read) and the
# Iceberg table fraud.accounts (for Athena). Credentials: AWS_PROFILE on the laptop.
import io

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

from src.settings import AWS_REGION, GLUE_DATABASE, S3_BUCKET

ACCOUNTS_KEY = "seed/accounts.parquet"


def bucket() -> str:
    """S3_BUCKET (set on the nodes), else the data bucket of the account the AWS profile is in (Terraform names it
    fraud-detection-<account id>), so the laptop tools follow the profile to another account."""
    if S3_BUCKET:
        return S3_BUCKET
    account = boto3.client("sts", region_name=AWS_REGION).get_caller_identity()["Account"]
    return f"fraud-detection-{account}"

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


def accounts_table(chunks) -> pa.Table:
    """One arrow table from chunks of account dicts, kept in id order (the generator reads the first N rows)."""
    return pa.concat_tables(pa.Table.from_pylist(chunk, schema=ACCOUNTS_SCHEMA) for chunk in chunks)


def write_accounts(table: pa.Table) -> None:
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="zstd")
    boto3.client("s3", region_name=AWS_REGION).put_object(
        Bucket=bucket(), Key=ACCOUNTS_KEY, Body=buffer.getvalue())
    print(f"[pool] wrote s3://{bucket()}/{ACCOUNTS_KEY}")

    from pyiceberg.catalog import load_catalog  # only needed when seeding

    catalog = load_catalog("glue", type="glue", **{"glue.region": AWS_REGION, "s3.region": AWS_REGION})
    catalog.load_table(f"{GLUE_DATABASE}.accounts").overwrite(table)
    print(f"[pool] overwrote Iceberg table {GLUE_DATABASE}.accounts")


def read_accounts(limit: int) -> list[dict]:
    """The first `limit` accounts of the seed (it is in id order: ACC_00000, ACC_00001, ...)."""
    s3 = boto3.client("s3", region_name=AWS_REGION)
    try:
        body = s3.get_object(Bucket=bucket(), Key=ACCOUNTS_KEY)["Body"].read()
    except s3.exceptions.NoSuchKey:
        return []
    return first_rows(pq.ParquetFile(io.BytesIO(body)), limit)


def first_rows(parquet: pq.ParquetFile, limit: int) -> list[dict]:
    rows = []
    for batch in parquet.iter_batches(batch_size=100_000):
        rows.extend(batch.slice(0, limit - len(rows)).to_pylist())
        if len(rows) >= limit:
            break
    return rows
