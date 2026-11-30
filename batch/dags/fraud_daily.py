"""fraud_daily: Bronze maintenance -> Silver (Spark) -> Gold (dbt on Athena) -> end-of-day report, for one batch day.

Not scheduled here: EventBridge Scheduler boots the batch-node at 00:30 Vietnam time, and deploy/run.sh
triggers this DAG with {"batch_date": "<yesterday>"} and powers the node off when the run ends.
"""
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

DAY = "{{ params.batch_date }}"
UNTIL = "{{ params.until }}"
NO_DATA_EXIT = 99  # fraud_batch.common.NO_DATA_EXIT


def spark_job(module: str, **kwargs) -> BashOperator:
    return BashOperator(task_id=module, bash_command=f"python -m fraud_batch.{module} --date {DAY} --until '{UNTIL}'", **kwargs)


with DAG(
    dag_id="fraud_daily",
    schedule=None,
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    params={"batch_date": Param(type="string", format="date", description="batch day (Vietnam time)"),
            "until": Param("", type="string", description="extend the day past midnight to this ISO timestamp")},
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["fraud", "batch"],
) as dag:
    maintain = spark_job("maintain_bronze")
    # no raw transactions that day -> exit 99 -> skipped, and so is Gold; the report still runs
    silver = spark_job("build_silver", skip_on_exit_code=NO_DATA_EXIT)
    gold = BashOperator(
        task_id="build_gold",
        bash_command=f"cd /opt/fraud_batch/dbt && /opt/dbt/bin/dbt build --vars '{{batch_date: \"{DAY}\"}}'",
    )
    report = spark_job("write_report", trigger_rule="none_failed")

    maintain >> silver >> gold >> report
