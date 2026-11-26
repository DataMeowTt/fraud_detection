"""Athena (Trino SQL) over the Iceberg tables of the Glue database, workgroup fraud-detection.
Credentials: the instance role (AWS SDK default chain)."""
import os
from datetime import datetime, timezone
from decimal import Decimal
from functools import cache

from botocore.exceptions import BotoCoreError
from fastapi import HTTPException
from pyathena import connect
from pyathena.error import Error as AthenaError

AWS_REGION = os.getenv("AWS_REGION", "ap-southeast-1")
ATHENA_WORKGROUP = os.getenv("ATHENA_WORKGROUP", "fraud-detection")
DB = os.getenv("GLUE_DATABASE", "fraud")

TIME_FORMAT = "%Y-%m-%d %H:%M:%S.%f"  # UTC, the format the FE parses (lib/format.js)


@cache
def connection():
    return connect(work_group=ATHENA_WORKGROUP, region_name=AWS_REGION, schema_name=DB)


def ts(dt: datetime) -> str:
    """A server-side datetime as a Trino literal (UTC)."""
    return f"TIMESTAMP '{dt.astimezone(timezone.utc).strftime(TIME_FORMAT)} UTC'"


def literal(value) -> str:
    """An execution parameter (`?`): Athena takes them as SQL literals."""
    if isinstance(value, datetime):
        return ts(value)
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def jsonable(value):
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).strftime(TIME_FORMAT)
    if isinstance(value, Decimal):
        return float(value)
    return value


def query(sql: str, *params) -> list[dict]:
    """Runs a query and returns the rows as dicts; `?` placeholders take `params` in order."""
    try:
        cursor = connection().cursor()
        cursor.execute(sql, [literal(p) for p in params] if params else None, paramstyle="qmark")
        columns = [c[0] for c in cursor.description]
        return [dict(zip(columns, map(jsonable, row))) for row in cursor.fetchall()]
    except AthenaError as e:
        raise HTTPException(502, f"Athena error: {str(e)[:400]}")
    except BotoCoreError as e:
        raise HTTPException(503, f"AWS unreachable: {e}")
