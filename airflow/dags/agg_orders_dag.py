"""DAG agg: data-aware — срабатывает по ассету iceberg://clean.orders (после clean)."""
import datetime
import os

from airflow.sdk import dag, task, Asset
from airflow.providers.standard.operators.bash import BashOperator

CLEAN_ASSET = Asset("iceberg://clean.orders")

PROJECT_DIR = os.environ.get("LAKEHOUSE_PROJECT_DIR", "/opt/airflow/project")


@dag(
    dag_id="agg_orders",
    schedule=[CLEAN_ASSET],
    start_date=datetime.datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["mini-lakehouse"],
)
def agg_orders():
    run_agg = BashOperator(
        task_id="run_agg_job",
        bash_command=f"cd {PROJECT_DIR} && docker compose --profile tools run --rm spark-jobs com.example.jobs.AggJob",
    )
    run_agg


agg_orders()
