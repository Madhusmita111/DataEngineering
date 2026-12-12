"""Stage 6A: Airflow DAG orchestrating the daily batch e-commerce pipeline."""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from airflow import DAG
from ingestion.monitoring import record_pipeline_run, send_alert

PROJECT_DIR = os.getenv("ECOMMERCE_PROJECT_DIR", "/opt/airflow/project")


def on_task_failure(context: dict) -> None:
    """Airflow failure callback logging error details and emitting an alert."""
    ti = context.get("task_instance")
    dag_id = ti.dag_id if ti else "batch_ecommerce_pipeline"
    task_id = ti.task_id if ti else "unknown_task"
    run_id = context.get("run_id", "manual")
    exc = str(context.get("exception", "unknown error"))

    record_pipeline_run(
        run_id=run_id,
        pipeline_name=dag_id,
        stage=task_id,
        status="FAILED",
        error_message=exc,
    )
    send_alert(
        title=f"Airflow Failure: {dag_id}.{task_id}",
        message=f"Run `{run_id}` failed with error: {exc}",
    )


def log_batch_success(**context: dict) -> None:
    """Record successful completion of the daily batch DAG."""
    run_id = context.get("run_id", "manual")
    record_pipeline_run(
        run_id=run_id,
        pipeline_name="batch_ecommerce_pipeline",
        stage="dag_complete",
        status="SUCCESS",
    )


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": on_task_failure,
}

with DAG(
    dag_id="batch_ecommerce_pipeline",
    default_args=default_args,
    description="Daily batch Olist ingestion -> PySpark Medallion -> Warehouse -> dbt tests",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["ecommerce", "batch", "pyspark", "dbt"],
) as dag:
    ingest_bronze = BashOperator(
        task_id="ingest_olist_batch",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "python -m ingestion.batch_ingestion --mode ${PIPELINE_MODE:-local} --ingestion-date {{ ds }}"
        ),
    )

    transform_silver = BashOperator(
        task_id="transform_silver_and_quarantine",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "python -m spark.silver.transform_silver --ingestion-date {{ ds }} --max-quarantine-pct 5.0"
        ),
    )

    build_gold = BashOperator(
        task_id="build_gold_star_schema",
        bash_command=f"cd {PROJECT_DIR} && python -m spark.gold.build_gold",
    )

    load_warehouse = BashOperator(
        task_id="load_warehouse",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "python -m sql.load_warehouse --target ${WAREHOUSE_TARGET:-postgres}"
        ),
    )

    dbt_run = BashOperator(
        task_id="dbt_run_models",
        bash_command=(
            f"cd {PROJECT_DIR}/dbt && "
            "dbt run --profiles-dir . --target ${DBT_TARGET:-postgres}"
        ),
    )

    dbt_test = BashOperator(
        task_id="dbt_test_quality",
        bash_command=(
            f"cd {PROJECT_DIR}/dbt && "
            "dbt test --profiles-dir . --target ${DBT_TARGET:-postgres}"
        ),
    )

    audit_success = PythonOperator(
        task_id="log_pipeline_success",
        python_callable=log_batch_success,
    )

    ingest_bronze >> transform_silver >> build_gold >> load_warehouse >> dbt_run >> dbt_test >> audit_success
