"""Apache Airflow DAG Orkestrasi Pipeline End-to-End Kualitas Udara & Cuaca."""

import json
import os
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

from src.analytics.eda_and_visualizations import generate_analytics_visualizations
from src.analytics.ml_aqi_predictor import run_ml_analytics
from src.common.config import (
    LATEST_METRICS_JSON,
    LINEAGE_FILE,
    QUARANTINE_THRESHOLD_PCT,
)
from src.common.notifications import (
    dag_failure_callback,
    send_alert,
    task_failure_callback,
    task_retry_callback,
)
from src.ingestion.openmeteo_ingestor import ingest_openmeteo_data
from src.modeling.warehouse_loader import load_star_schema
from src.transformation.transform_weather_aq import (
    benchmark_polars_vs_pandas,
    transform_airquality_data,
)
from src.validation.quarantine import validate_and_quarantine


def task_extract_openmeteo(**context):
    started_at = datetime.now(timezone.utc).isoformat()
    context["ti"].xcom_push(key="pipeline_started_at", value=started_at)
    sample_mode = Variable.get("aq_sample_mode", default_var="false").lower() == "true"
    stats = ingest_openmeteo_data(use_watermark=True, sample_mode=sample_mode)
    return stats


def task_validate_contract(**context):
    default_fail = os.getenv("SIMULATE_FAILURE", "false")
    sim_fail = (
        Variable.get("simulate_failure", default_var=default_fail).lower() == "true"
    )
    if sim_fail:
        raise ValueError(
            "SIMULATED FAILURE: Validasi kontrak data sengaja digagalkan!"
        )

    inject_probes = (
        Variable.get("inject_dq_probes", default_var="false").lower() == "true"
    )
    _, _, summary = validate_and_quarantine(inject_probe_anomalies=inject_probes)
    return summary


def task_transform_polars(**context):
    q_summary = context["ti"].xcom_pull(task_ids="validate_data_contract") or {}

    valid_df, _, _ = validate_and_quarantine(inject_probe_anomalies=False)
    processed_df, impact = transform_airquality_data(
        valid_df,
        raw_joined_count=q_summary.get("total_merged_records", len(valid_df)),
        quarantine_count=q_summary.get("quarantined_records", 0),
    )
    bench = benchmark_polars_vs_pandas(processed_df, scale_factor=10)
    return {"impact": impact, "benchmark": bench}


def task_load_duckdb(**context):
    return load_star_schema()


def task_ml_and_visuals(**context):
    ml_summary = run_ml_analytics()
    charts = generate_analytics_visualizations()
    return {"ml_r2": ml_summary["random_forest_regressor"]["r2"], "charts": charts}


def task_evaluate_sla(**context):
    ti = context["ti"]
    started_iso = ti.xcom_pull(
        task_ids="extract_openmeteo_api", key="pipeline_started_at"
    )
    q_summary = ti.xcom_pull(task_ids="validate_data_contract") or {}
    dw_stats = ti.xcom_pull(task_ids="load_duckdb_star_schema") or {}

    end_dt = datetime.now(timezone.utc)
    start_dt = datetime.fromisoformat(started_iso) if started_iso else end_dt
    duration_s = round((end_dt - start_dt).total_seconds(), 2)
    q_rate = q_summary.get("quarantine_rate_pct", 0.0)

    metrics = {
        "dag_id": context["dag"].dag_id,
        "run_id": ti.run_id,
        "measured_at_utc": end_dt.isoformat(),
        "execution_duration_seconds": duration_s,
        "quarantine_rate_pct": q_rate,
        "warehouse_rows": dw_stats.get("fact_rows", 0),
        "quarantine_alert": q_rate > QUARANTINE_THRESHOLD_PCT,
    }
    LATEST_METRICS_JSON.write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    lineage_payload = {
        "run_id": ti.run_id,
        "dag_id": context["dag"].dag_id,
        "updated_utc": end_dt.isoformat(),
    }
    LINEAGE_FILE.write_text(json.dumps(lineage_payload, indent=2), encoding="utf-8")
    if metrics["quarantine_alert"]:
        send_alert(f"Quarantine threshold exceeded ({q_rate}%)", severity="WARNING")
    return metrics


with DAG(
    dag_id="airquality_end_to_end_pipeline",
    description=(
        "End-to-End Open-Meteo -> Pydantic -> Polars -> DuckDB Star Schema -> ML"
    ),
    start_date=days_ago(1),
    schedule_interval="@daily",
    catchup=False,
    on_failure_callback=dag_failure_callback,
    default_args={
        "owner": "adnan-oktar",
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
        "on_failure_callback": task_failure_callback,
        "on_retry_callback": task_retry_callback,
    },
    tags=["final-project", "airquality", "duckdb", "ml"],
) as dag:
    t1_extract = PythonOperator(
        task_id="extract_openmeteo_api", python_callable=task_extract_openmeteo
    )
    t2_validate = PythonOperator(
        task_id="validate_data_contract", python_callable=task_validate_contract
    )
    t3_transform = PythonOperator(
        task_id="transform_and_feature_engineering",
        python_callable=task_transform_polars,
    )
    t4_load = PythonOperator(
        task_id="load_duckdb_star_schema", python_callable=task_load_duckdb
    )
    t5_ml = PythonOperator(
        task_id="train_ml_and_detect_anomalies", python_callable=task_ml_and_visuals
    )
    t6_sla = PythonOperator(
        task_id="evaluate_sla_and_lineage", python_callable=task_evaluate_sla
    )

    t1_extract >> t2_validate >> t3_transform >> t4_load >> t5_ml >> t6_sla
