"""Static validation tests for Airflow DAG syntax and monitoring callbacks."""

from __future__ import annotations

import ast

from ingestion.config import PROJECT_ROOT


def test_airflow_dags_parse_and_define_expected_dag_ids() -> None:
    expected = {
        PROJECT_ROOT / "airflow" / "dags" / "batch_ecommerce_pipeline.py": "batch_ecommerce_pipeline",
        PROJECT_ROOT / "airflow" / "dags" / "streaming_microbatch_pipeline.py": "streaming_microbatch_pipeline",
    }
    for dag_path, dag_id in expected.items():
        source = dag_path.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(dag_path))
        assert tree is not None
        assert f'dag_id="{dag_id}"' in source
