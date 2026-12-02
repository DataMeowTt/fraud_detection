from datetime import date, datetime, timedelta, timezone

import pytest

from fraud_batch import build_silver, maintain_bronze
from fraud_batch.common import NO_DATA_EXIT, day_window
from tests import bronze_fixture

DAY = date(2026, 11, 26)


@pytest.fixture(scope="module")
def bronze(spark):
    start, _ = day_window(DAY)
    return bronze_fixture.create(spark, "fraud", start)


def silver(spark, name):
    """The test day's rows (other test modules share the catalog and write other days)."""
    return spark.table(f"lake.fraud_silver.{name}").filter(f"batch_date = DATE '{DAY}'")


def run(module, day, monkeypatch):
    monkeypatch.setattr("sys.argv", ["job", "--date", day.isoformat()])
    module.main()


def test_maintain_bronze_runs(spark, bronze, monkeypatch):
    before = spark.table("lake.fraud.raw_transactions").count()
    run(maintain_bronze, DAY, monkeypatch)
    assert spark.table("lake.fraud.raw_transactions").count() == before


def test_silver_matches_ground_truth(spark, bronze, monkeypatch):
    raw, dec, enr = bronze
    run(build_silver, DAY, monkeypatch)
    tx = silver(spark, "transactions").toPandas()

    assert len(tx) == len(raw) == tx.tx_id.nunique()             # duplicates removed, raw is the driver
    assert (~tx.has_decision).sum() == len(raw) - len({d[0] for d in dec})

    flagged = {d[0] for d in dec if d[10] in ("BLOCK", "ALERT")}
    fraud = {r[0] for r in raw if r[20]}
    expected = {"TP": len(fraud & flagged), "FN": len(fraud - flagged), "FP": len(flagged - fraud)}
    got = tx.outcome.value_counts().to_dict()
    assert {k: got.get(k, 0) for k in expected} == expected

    rule = tx[tx.decided_by == "RULE"]
    assert (rule.detector == rule.rule_hit).all()
    ml_fraud_caught = tx[(tx.outcome == "TP") & (tx.intended_layer == "ML")]
    assert ml_fraud_caught.caught_by_intended_layer.all()
    assert tx.city.dropna().eq("Hanoi").all()
    assert (tx.latency_ms.dropna() > 0).all()

    feats = silver(spark, "ml_features").toPandas()
    assert len(feats) == len(enr) and feats.is_fraud.notna().all()
    assert silver(spark, "dlq_records").count() == 1
    assert spark.table("lake.fraud_silver.accounts").count() == 200

    checks = silver(spark, "quality_checks").toPandas().set_index("check_name")
    assert checks.loc["decision_duplicates", "value"] == 5
    assert not checks.loc["feature_null_rate:tx_count_1h", "passed"]   # ~30% missing in the fixture
    # null outside P2P by design: measured on P2P transactions only, where none is missing
    assert checks.loc["feature_null_rate:target_receiving_3h", "value"] == 0.0
    assert checks.loc["non_positive_amount", "passed"]


def test_silver_rerun_is_idempotent(spark, bronze, monkeypatch):
    run(build_silver, DAY, monkeypatch)
    assert silver(spark, "transactions").count() == len(bronze[0])


def test_day_without_data_exits_no_data(spark, bronze, monkeypatch):
    with pytest.raises(SystemExit) as e:
        run(build_silver, date(2026, 1, 1), monkeypatch)
    assert e.value.code == NO_DATA_EXIT


def test_until_extends_the_day_past_midnight_only():
    start, end = day_window(DAY)
    assert end - start == timedelta(days=1)
    assert day_window(DAY, "2026-11-26T18:31:00+00:00") == (start, datetime(2026, 11, 26, 18, 31, tzinfo=timezone.utc))
    assert day_window(DAY, "2026-11-26T10:00:00+00:00") == (start, end)  # a run that ended before midnight
