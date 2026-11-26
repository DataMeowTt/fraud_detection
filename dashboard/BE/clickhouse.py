import json
import os
import urllib.error
import urllib.parse
import urllib.request

from fastapi import HTTPException

CLICKHOUSE_URL = os.getenv("CLICKHOUSE_URL", "http://localhost:8123")
CLICKHOUSE_DB = os.getenv("CLICKHOUSE_DB", "fraud_detection")


# Runs a query over ClickHouse's HTTP API and returns the rows as dicts; {name:Type} placeholders take `params`.
def query(sql: str, **params) -> list[dict]:
    args = {
        "database": CLICKHOUSE_DB,
        "output_format_json_quote_64bit_integers": 0,
        "output_format_json_quote_decimals": 0,
        **{f"param_{k}": v for k, v in params.items()},
    }
    request = urllib.request.Request(
        f"{CLICKHOUSE_URL}/?{urllib.parse.urlencode(args)}",
        data=(sql + "\nFORMAT JSON").encode(),
    )
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            return json.load(response)["data"]
    except urllib.error.HTTPError as e:
        raise HTTPException(502, f"ClickHouse error: {e.read().decode(errors='replace')[:400]}")
    except OSError as e:
        raise HTTPException(503, f"ClickHouse unreachable at {CLICKHOUSE_URL}: {e}")
