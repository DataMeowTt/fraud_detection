from datetime import date

from fraud_batch import write_report


def test_day_without_gold_gets_a_no_activity_report(spark, tmp_path, monkeypatch):
    monkeypatch.setenv("REPORT_URI", str(tmp_path / "reports"))
    monkeypatch.setattr("sys.argv", ["job", "--date", "2026-01-02"])
    write_report.main()

    html = (tmp_path / "reports" / "2026-01-02.html").read_text()
    assert "không có giao dịch" in html
    row = spark.table("lake.fraud_gold.daily_report").filter("batch_date = DATE '2026-01-02'").collect()
    assert len(row) == 1 and row[0].has_data is False and row[0].batch_date == date(2026, 1, 2)


def test_day_with_data_writes_its_daily_report_row(spark, tmp_path, monkeypatch):
    """The report's numbers come from pandas (numpy scalars): the daily_report row must still be written."""
    import pandas as pd

    det = pd.DataFrame([
        dict(sim_date=date(2031, 1, 1), fraud_pattern="NONE", decided_by="RULE", n_tx=10_000, n_fraud=0, tp=0, fp=5,
             fn=0, tn=9_995, n_wrong_layer=0, amount_fraud_blocked=0, amount_fraud_alerted=0, amount_fraud_leaked=0,
             amount_normal_blocked=5_000_000),
        dict(sim_date=date(2031, 1, 1), fraud_pattern="SCAM_TRANSFER", decided_by="ML", n_tx=40, n_fraud=40, tp=33,
             fp=0, fn=7, tn=0, n_wrong_layer=1, amount_fraud_blocked=900_000_000, amount_fraud_alerted=0,
             amount_fraud_leaked=70_000_000, amount_normal_blocked=0),
    ])
    marts = {
        "mart_detection_daily": det,
        "mart_hourly_profile": pd.DataFrame([dict(sim_hour=1, n_tx=10_040, n_fraud=40, tp=33, fn=7, fp=5)]),
        "mart_ml_threshold": pd.DataFrame([dict(threshold=0.5, tp=33, fp=2, fn=7, tn=9_000, precision=0.94,
                                                recall=0.83, f1=0.88)]),
        "mart_feature_drift": pd.DataFrame([dict(feature="amount", null_rate=0.0, mean=1.0, psi=None)]),
        "mart_mule_receivers": pd.DataFrame([dict(account_id="ACC_3000001", n_victims=3, n_senders=3, n_received=3,
                                                  amount_fraud=10, amount_fraud_leaked=1, n_flagged=2, n_fraud=3,
                                                  is_pool_account=False)]),
        "mart_segment_risk": pd.DataFrame([dict(persona="RETIREE", kyc_level="BASIC", age_bucket=">1y",
                                                n_accounts=100, n_tx=5_000, n_victims=3, amount_lost=9,
                                                n_false_alarm=2)]),
        "mart_ops_hourly": pd.DataFrame([dict(real_hour=10, decided_by="ML", n_tx=10_040, p99_ms=320.0,
                                              n_over_sla=0)]),
        "mart_data_quality": pd.DataFrame([dict(source="CHECK", name="no_decision_rate", level="ERROR",
                                                value=0.0, threshold=0.001, passed=True)]),
    }
    monkeypatch.setattr(write_report, "read_mart", lambda spark, name, days: marts.get(name, pd.DataFrame()) if days else pd.DataFrame())
    monkeypatch.setattr(write_report, "history", lambda spark, day: [])
    monkeypatch.setenv("REPORT_URI", str(tmp_path / "reports"))
    monkeypatch.setattr("sys.argv", ["job", "--date", "2026-01-03"])
    write_report.main()

    row = spark.table("lake.fraud_gold.daily_report").filter("batch_date = DATE '2026-01-03'").collect()
    assert len(row) == 1 and row[0].has_data is True
    assert row[0].recall == 33 / 40 and row[0].n_tx == 10_040
