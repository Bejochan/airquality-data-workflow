"""Pengujian integritas DAG Airflow (struktur task, dependensi, retry, callbacks)."""

import ast
from pathlib import Path

DAG_FILE = Path(__file__).resolve().parents[2] / "dags" / "airquality_pipeline_dag.py"


def test_dag_file_syntax_and_required_structure():
    source = DAG_FILE.read_text(encoding="utf-8")
    tree = ast.parse(source)
    assert tree is not None

    assert 'dag_id="airquality_end_to_end_pipeline"' in source
    assert 'schedule_interval="@daily"' in source
    assert "on_failure_callback" in source
    assert "on_retry_callback" in source
    assert (
        "t1_extract >> t2_validate >> t3_transform >> t4_load >> t5_ml >> t6_sla"
        in source
    )


def test_dag_defines_all_six_task_callables():
    source = DAG_FILE.read_text(encoding="utf-8")
    tree = ast.parse(source)
    fn_names = {
        node.name for node in ast.walk(tree) if isinstance(node, ast.FunctionDef)
    }
    expected_callables = {
        "task_extract_openmeteo",
        "task_validate_contract",
        "task_transform_polars",
        "task_load_duckdb",
        "task_ml_and_visuals",
        "task_evaluate_sla",
    }
    assert expected_callables.issubset(fn_names)
