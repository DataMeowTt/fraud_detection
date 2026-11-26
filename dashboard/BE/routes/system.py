from fastapi import APIRouter, HTTPException

from athena import ATHENA_WORKGROUP, jsonable
from cache import ttl_cache
from lake_stats import decisions
from sim_window import clock as run_clock

router = APIRouter()


# reads the Iceberg metadata (Glue + S3): no Athena query
@router.get("/api/health")
def health():
    try:
        decisions.files()
    except Exception as e:
        raise HTTPException(503, f"Iceberg catalog unreachable: {e}")
    return {"status": "ONLINE", "athena_workgroup": ATHENA_WORKGROUP}


@router.get("/api/clock")
@ttl_cache
def clock():
    return {k: jsonable(v) for k, v in run_clock().items()}
