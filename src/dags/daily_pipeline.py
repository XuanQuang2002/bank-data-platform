"""Daily batch pipeline: wait for day D to close, then reference tables, silver, gold, dbt."""

from datetime import datetime, timedelta

from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, AsyncCallback, DeadlineAlert, DeadlineReference
from airflow.timetables.interval import CronDataIntervalTimetable
from pipeline_alerts import deadline_missed

# Each job runs in its own container, exactly as in the README.
SPARK_SUBMIT = (
    'cd "$REPO_DIR" && docker compose run --rm spark-batch '
    "/opt/spark/bin/spark-submit --master 'local[*]' --driver-memory 1g"
)

with DAG(
    dag_id="daily_pipeline",
    # Interval schedule: the run for day D starts after D ends, and {{ ds }} is D.
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=datetime(2026, 12, 1),
    catchup=False,
    # Retries are safe because every job is idempotent.
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(hours=1),
        callback=AsyncCallback(deadline_missed),
    ),
):
    wait_for_day = SqlSensor(
        task_id="wait_for_day",
        conn_id="bank_source",
        # Day D has closed once a transaction from D + 1 exists.
        sql="select exists (select 1 from berka.trans where created_at >= date '{{ ds }}' + 1)",
        mode="reschedule",
        poke_interval=timedelta(minutes=5),
        timeout=timedelta(hours=6),
    )
    reference_tables = BashOperator(
        task_id="reference_tables",
        bash_command=SPARK_SUBMIT + " /opt/batch/reference_tables.py",
    )
    silver = BashOperator(
        task_id="silver",
        bash_command=(
            SPARK_SUBMIT
            + " --class bank.batch.SilverTransactions /opt/jobs/streaming.jar --date {{ ds }}"
        ),
    )
    gold = BashOperator(
        task_id="gold",
        bash_command=SPARK_SUBMIT + " /opt/batch/gold_daily_balance.py --date {{ ds }}",
    )
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command='cd "$REPO_DIR" && docker compose run --rm -e RUN_DATE={{ ds }} dbt build',
    )

    wait_for_day >> reference_tables >> silver >> gold >> dbt_build
