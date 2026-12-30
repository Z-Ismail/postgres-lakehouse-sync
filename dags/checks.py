"""Check every table against Postgres every 15 minutes, and tidy the lakehouse each night."""

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

TABLES = ["customers", "products", "orders", "order_items", "payments"]

with DAG(
    "check_the_copy",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,  # one Spark at a time, which also spreads the work Postgres does
    default_args={"cwd": "/app", "execution_timeout": timedelta(minutes=10)},
):
    for table in TABLES:
        # Fails if the table is still wrong after a repair, or couldn't be checked.
        BashOperator(
            task_id=f"check_{table}",
            bash_command=f"pgsync check {table} --repair",
            retries=2,
            retry_delay=timedelta(minutes=1),
        )

with DAG(
    "tidy_the_lakehouse",
    schedule="30 3 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args={"cwd": "/app"},
):
    BashOperator(task_id="tidy", bash_command="pgsync tidy", retries=1)
