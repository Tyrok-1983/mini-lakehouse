"""DAG maintenance: ежедневная компакция, expire_snapshots, remove_orphan_files."""
import datetime
import os

from airflow.sdk import dag, task
from airflow.providers.standard.operators.bash import BashOperator

PROJECT_DIR = os.environ.get("LAKEHOUSE_PROJECT_DIR", "/opt/airflow/project")


@dag(
    dag_id="iceberg_maintenance",
    schedule="0 2 * * *",
    start_date=datetime.datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["mini-lakehouse", "maintenance"],
)
def iceberg_maintenance():
    run_maintenance = BashOperator(
        task_id="run_maintenance_job",
        bash_command=f"cd {PROJECT_DIR} && docker compose --profile tools run --rm spark-jobs com.example.jobs.MaintenanceJob",
    )
    run_maintenance


iceberg_maintenance()
