"""Empty the transaction tables of the Glue database "fraud" so the next generator run starts from nothing.

    AWS_PROFILE=fraud-detection python infra/iceberg/reset_tables.py            # show what would be deleted
    AWS_PROFILE=fraud-detection python infra/iceberg/reset_tables.py --apply    # delete it

Each table is dropped from Glue, its folder under warehouse/ is deleted from S3 (data + metadata, so nothing is left to
pay for), and it is created again, empty, with the schema of create_tables.py. accounts and dlq_records are kept.
Refuses to run while a stack-node is up: Flink would keep committing into the dropped tables.
"""
import argparse
import sys

import boto3

from create_tables import DATABASE, PROPERTIES, REGION, TABLES
from pyiceberg.catalog import load_catalog

TX_TABLES = ["raw_transactions", "decision_transactions", "enriched_transactions"]
PROJECT = "fraud-detection"


def running_stack_node(ec2) -> str | None:
    reservations = ec2.describe_instances(Filters=[
        {"Name": "tag:Project", "Values": [PROJECT]},
        {"Name": "tag:Role", "Values": ["stack"]},
        {"Name": "instance-state-name", "Values": ["pending", "running", "stopping"]},
    ])["Reservations"]
    ids = [i["InstanceId"] for r in reservations for i in r["Instances"]]
    return ids[0] if ids else None


def split_s3(location: str) -> tuple[str, str]:
    bucket, _, prefix = location.removeprefix("s3://").partition("/")
    return bucket, prefix.rstrip("/") + "/"


def delete_prefix(s3, bucket: str, prefix: str) -> int:
    deleted = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        keys = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if keys:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": keys, "Quiet": True})
            deleted += len(keys)
    return deleted


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true", help="delete the data and recreate the tables")
    args = parser.parse_args()

    session = boto3.Session(region_name=REGION)
    node = running_stack_node(session.client("ec2"))
    if node:
        sys.exit(f"stack-node {node} is running: stop it first (infra/scripts/down.sh), or Flink keeps writing.")

    s3 = session.client("s3")
    catalog = load_catalog("glue", type="glue", **{"glue.region": REGION, "s3.region": REGION})

    for name in TX_TABLES:
        identifier = f"{DATABASE}.{name}"
        table_schema, spec, order = TABLES[name]
        if not catalog.table_exists(identifier):
            print(f"+ {identifier}: missing, will be created")
            location = None
        else:
            table = catalog.load_table(identifier)
            location = table.location()
            snapshot = table.current_snapshot()
            records = snapshot.summary.additional_properties.get("total-records", "0") if snapshot else "0"
            print(f"- {identifier}: {int(records):,} rows at {location}")

        if not args.apply:
            continue
        if location:
            catalog.drop_table(identifier)          # Glue entry only: the files are removed below
            bucket, prefix = split_s3(location)
            print(f"  dropped, {delete_prefix(s3, bucket, prefix):,} S3 objects deleted")
        catalog.create_table(identifier, schema=table_schema, partition_spec=spec, sort_order=order,
                             properties=PROPERTIES)
        print("  created again, empty")

    if not args.apply:
        print("\nDry run. Re-run with --apply to delete these rows (cannot be undone).")


if __name__ == "__main__":
    main()
