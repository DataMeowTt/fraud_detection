# Fraud detection: batch layer

Nightly job on the AWS batch-node for one batch day D (a real day in Vietnam time, `produced_at` in
[D 00:00, D+1 00:00)). Design: `../fraud_batch_design.docx`.

```
fraud.* (Bronze, Iceberg, written by Flink)
  └─ maintain_bronze   Spark: compact the day's small files, expire old snapshots
  └─ build_silver      Spark: fraud_silver.{transactions, ml_features, accounts, dlq_records, quality_checks}
  └─ build_gold        dbt on Athena: fraud_gold.{dim_*, fact_alert, mart_*}
  └─ write_report      Spark: s3://<bucket>/reports/daily/D.html + fraud_gold.daily_report
```

The dashboard shows the result in its **Batch / Gold** tab (marts as charts, and the HTML report itself).

**After a Benchmark 6h** (dashboard option, on by default) the stack-node starts a Spot batch-node ~3 min after the
run finished, tagged `BatchDates` (the real day(s) the run wrote: two when it crossed midnight) and `Notify=true`:
`deploy/run.sh` runs `fraud_daily` for each day in turn, then `fraud_batch.notify` emails the outcome (state per
day, headline, KPIs, highlights, recommendations, report and log paths) through the SNS topic `fraud-detection-notify`
(addresses in `notify_emails`, `terraform.tfvars`; each confirms the AWS subscription email once), and the node
powers off.

| Path | |
|---|---|
| `fraud_batch/` | Spark jobs (`python -m fraud_batch.<job> --date D`), report logic + template |
| `dbt/` | dbt project `fraud_gold` (`dbt build --vars '{batch_date: "D"}'`) |
| `dags/fraud_daily.py` | Airflow DAG (triggered, not scheduled) |
| `deploy/` | batch-node: `docker-compose.yml`, `start.sh`, `run.sh` |
| `Dockerfile` | image `fraud-detection/batch` (Airflow 3.2, JRE 17, PySpark 3.5, Iceberg 1.9.2, dbt-athena) |

## Run on AWS

```bash
infra/scripts/build-images.sh --push batch          # image
infra/scripts/deploy.sh batch batch/deploy           # compose + scripts -> s3://<bucket>/deploy/batch/
infra/scripts/up.sh batch --date 2026-11-26 --keep   # one day by hand; without --keep it powers off at the end
infra/scripts/tunnel.sh airflow                      # Airflow UI on http://localhost:8088
```

Nightly: `batch_schedule_enabled = true` in Terraform; EventBridge Scheduler starts the node at 00:30 and
it processes yesterday. Airflow logs: `s3://<bucket>/batch-logs/D/`.

## Tests (local, no AWS)

Java 17 and the Iceberg Spark runtime jar are needed; the Gold test also needs a local Trino
(Athena engine v3 is Trino), into which the Spark-built Silver tables are copied before `dbt build --target trino`.

```bash
pip install pyspark==3.5.6 setuptools pandas jinja2 boto3 pytest trino dbt-core==1.11.17 dbt-trino==1.11.0
curl -fsSLO https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.9.2/iceberg-spark-runtime-3.5_2.12-1.9.2.jar
docker run -d --name batch-test-trino -p 8090:8080 trinodb/trino:476

JAVA_HOME=$(/usr/libexec/java_home -v 17) SPARK_JARS=$PWD/iceberg-spark-runtime-3.5_2.12-1.9.2.jar \
  TRINO_PORT=8090 pytest tests
```
