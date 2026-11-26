#!/bin/sh
# Loads the ML account profile from s3://$S3_BUCKET/seed/accounts.parquet into Redis (load_accounts.py).
# Runs in a python:3.12-slim container (redis-init) on `docker compose up`, and again after the pool is re-seeded:
#   docker compose --env-file /etc/fraud/instance.env run --rm redis-init
set -e

pip install --quiet --no-cache-dir --disable-pip-version-check --root-user-action=ignore \
    pyarrow==19.0.1 boto3==1.40.0 redis==5.2.1
exec python "$(dirname "$0")/load_accounts.py"
