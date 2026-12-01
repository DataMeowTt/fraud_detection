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
# Athena returns the stored result of an identical query run in the last RESULT_REUSE_MINUTES instead of scanning
# again; a query's text names its window, and the window moves as soon as new data lands, so a reuse is never stale.
RESULT_REUSE_MINUTES = 60

TIME_FORMAT = "%Y-%m-%d %H:%M:%S.%f"  # UTC, the format the FE parses (lib/format.js)


@cache
def connection():
    return connect(work_group=ATHENA_WORKGROUP, region_name=AWS_REGION, schema_name=DB,
                   result_reuse_enable=True, result_reuse_minutes=RESULT_REUSE_MINUTES)


def utc(dt: datetime) -> datetime:
    """Athena returns `timestamp` (e.g. from_unixtime) as naive datetimes that are UTC; astimezone() alone would
    read them as the server's local time."""
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def ts(dt: datetime) -> str:
    """A server-side datetime as a Trino literal (UTC)."""
    return f"TIMESTAMP '{utc(dt).strftime(TIME_FORMAT)} UTC'"


def literal(value) -> str:
    """An execution parameter (`?`): Athena takes them as SQL literals."""
    if isinstance(value, datetime):
        return ts(value)
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def jsonable(value):
    if isinstance(value, datetime):
        return utc(value).strftime(TIME_FORMAT)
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
