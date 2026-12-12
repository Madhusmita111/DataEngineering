"""Stage 6B: Airflow DAG for micro-batch streaming order ingestion & processing."""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator

from airflow import DAG
from airflow.dags.batch_ecommerce_pipeline import on_task_failure

PROJECT_DIR = os.getenv("ECOMMERCE_PROJECT_DIR", "/opt/airflow/project")

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": on_task_failure,
}

with DAG(
    dag_id="streaming_microbatch_pipeline",
    default_args=default_args,
    description="Micro-batch consumer for simulated live order events -> Silver -> incremental dbt",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["ecommerce", "streaming", "kinesis", "spark"],
) as dag:
    consume_stream = BashOperator(
        task_id="consume_streaming_orders",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "python -m streaming.kinesis_consumer --mode ${STREAM_MODE:-local}"
        ),
    )

    spark_stream_batch = BashOperator(
        task_id="spark_structured_streaming_microbatch",
        bash_command=f"cd {PROJECT_DIR} && python -m spark.streaming.stream_orders",
    )

    consume_stream >> spark_stream_batch
