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
