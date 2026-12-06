"""DAG clean: по расписанию запускает CleanJob (MERGE raw -> clean)."""
import datetime
import os

from airflow.sdk import dag, task, Asset
from airflow.providers.standard.operators.bash import BashOperator

CLEAN_ASSET = Asset("iceberg://clean.orders")

PROJECT_DIR = os.environ.get("LAKEHOUSE_PROJECT_DIR", "/opt/airflow/project")


@dag(
    dag_id="clean_orders",
    schedule="*/10 * * * *",
    start_date=datetime.datetime(2026, 12, 1),
    catchup=True,
    max_active_runs=1,
    tags=["mini-lakehouse"],
)
def clean_orders():
    run_clean = BashOperator(
        task_id="run_clean_job",
        bash_command=f"cd {PROJECT_DIR} && docker compose --profile tools run --rm spark-jobs com.example.jobs.CleanJob",
        outlets=[CLEAN_ASSET],
    )
    run_clean


clean_orders()
