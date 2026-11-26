"""Gold (dbt) on a local Trino: Athena engine v3 is Trino, so the models' SQL is checked for real.

    docker run -d --name batch-test-trino -p 8090:8080 trinodb/trino:476
    TRINO_PORT=8090 SPARK_JARS=... pytest tests/test_gold_trino.py

Silver is built by Spark for two days (the first is the drift baseline), copied into Trino's memory catalog,
then `dbt build --target trino` runs for the second day. The report is rendered from the resulting marts.
"""
import os
import subprocess
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd
import pytest

from fraud_batch import build_silver, report
from fraud_batch.common import day_window
from tests import bronze_fixture

DAY = date(2026, 11, 26)
BASELINE = DAY - timedelta(days=1)
DBT_DIR = Path(__file__).resolve().parents[1] / "dbt"
SILVER_TABLES = ["transactions", "ml_features", "accounts", "dlq_records", "quality_checks"]
TRINO_TYPES = {"string": "varchar", "bigint": "bigint", "int": "integer", "double": "double", "float": "real",
               "boolean": "boolean", "date": "date", "timestamp": "timestamp(6) with time zone",
               "array<string>": "array(varchar)"}

pytestmark = pytest.mark.skipif(not os.getenv("TRINO_PORT"), reason="TRINO_PORT (local Trino) not set")


def literal(v) -> str:
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float)):
        return repr(float(v)) if isinstance(v, float) else str(v)
    if isinstance(v, datetime):
        return f"TIMESTAMP '{v:%Y-%m-%d %H:%M:%S.%f} UTC'"
    if isinstance(v, date):
        return f"DATE '{v.isoformat()}'"
    if isinstance(v, list):
        return "ARRAY[" + ", ".join(literal(x) for x in v) + "]" if v else "CAST(ARRAY[] AS array(varchar))"
    return "'" + str(v).replace("'", "''") + "'"


@pytest.fixture(scope="module")
def trino():
    import trino as trino_client
    conn = trino_client.dbapi.connect(host="localhost", port=int(os.environ["TRINO_PORT"]), user="test",
                                      catalog="memory")
    cur = conn.cursor()

    def sql(q):
        cur.execute(q)
        return cur.fetchall()
    for schema in ("fraud_silver", "fraud_gold"):
        tables = sql(f"SHOW TABLES FROM memory.{schema}") if [schema] in sql("SHOW SCHEMAS") else []
        for (t,) in tables:
            sql(f"DROP TABLE memory.{schema}.{t}")
        sql(f"CREATE SCHEMA IF NOT EXISTS memory.{schema}")
    return sql


@pytest.fixture(scope="module")
def silver(spark, trino, monkeypatch_module):
    for i, day in enumerate([BASELINE, DAY]):
        bronze_fixture.create(spark, "fraud", day_window(day)[0], n=4000 + i * 500)
        monkeypatch_module.setattr("sys.argv", ["job", "--date", day.isoformat()])
        build_silver.main()
    for name in SILVER_TABLES:
        df = spark.table(f"lake.fraud_silver.{name}")
        cols = [(f.name, TRINO_TYPES[f.dataType.simpleString()]) for f in df.schema.fields]
        trino(f"CREATE TABLE memory.fraud_silver.{name} ("
              + ", ".join(f'"{c}" {t}' for c, t in cols) + ")")
        rows = df.collect()
        for i in range(0, len(rows), 400):
            values = ", ".join("(" + ", ".join(literal(v) for v in r) + ")" for r in rows[i:i + 400])
            trino(f"INSERT INTO memory.fraud_silver.{name} VALUES {values}")
    return spark.table("lake.fraud_silver.transactions").filter(f"batch_date = DATE '{DAY}'").toPandas()


@pytest.fixture(scope="module")
def monkeypatch_module():
    mp = pytest.MonkeyPatch()
    yield mp
    mp.undo()


def dbt(*args):
    env = {**os.environ, "DBT_TARGET": "trino", "DBT_PROFILES_DIR": str(DBT_DIR)}
    p = subprocess.run(["dbt", *args, "--vars", f"{{batch_date: '{DAY}'}}"], cwd=DBT_DIR, env=env,
                       capture_output=True, text=True)
    print(p.stdout[-6000:], p.stderr[-3000:])
    assert p.returncode == 0, "dbt failed"


def mart(trino, name) -> pd.DataFrame:
    import trino as trino_client  # noqa: F401  (connection comes from the fixture)
    rows = trino(f"SELECT * FROM memory.fraud_gold.{name}")
    cols = [c[0] for c in trino(f"DESCRIBE memory.fraud_gold.{name}")]
    return pd.DataFrame(rows, columns=cols)


def test_dbt_build_and_report(trino, silver, tmp_path):
    dbt("build")

    det = mart(trino, "mart_detection_daily")
    assert det.n_tx.sum() == len(silver)
    for k in ("TP", "FP", "FN", "TN"):
        assert det[k.lower()].sum() == (silver.outcome == k).sum()
    assert det.amount_fraud_leaked.sum() == silver[(silver.is_fraud) & (~silver.is_flagged)].amount.sum()

    thr = mart(trino, "mart_ml_threshold").set_index("threshold")
    scored = silver[silver.ml_score.notna()]
    tp_at_half = ((scored.ml_score >= 0.5) & scored.is_fraud).sum()
    assert thr.loc[0.5, "tp"] == tp_at_half
    assert len(thr) == 19

    drift = mart(trino, "mart_feature_drift")
    assert len(drift) == 24 and drift.psi.notna().all()
    assert (drift.baseline_batch_date == BASELINE).all()
    assert drift.set_index("feature").loc["tx_count_1h", "null_rate"] > 0.2

    mules = mart(trino, "mart_mule_receivers")
    assert mules[mules.account_id.str.startswith("ACC_9")].is_pool_account.eq(False).all()
    assert mules.n_received.sum() == (silver.counterparty_type == "P2P").sum()

    ops = mart(trino, "mart_ops_hourly")
    assert ops.n_tx.sum() == len(silver) and ops.real_hour.between(0, 23).all()
    dq = mart(trino, "mart_data_quality")
    assert (dq.source == "DLQ").sum() == 1

    cur = {m: mart(trino, m) for m in report.MARTS}
    ctx = report.build_context(DAY, cur, {"mart_detection_daily": pd.DataFrame()}, [])
    html = report.render(ctx)
    (tmp_path / "report.html").write_text(html)
    assert ctx["has_data"] and "Recall" in html and ctx["recommendations"]
    print(tmp_path / "report.html")
