"""Apache Airflow DAG Orkestrasi Pipeline End-to-End Kualitas Udara & Cuaca."""

import os
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

from src.analytics.eda_and_visualizations import generate_analytics_visualizations
from src.analytics.ml_aqi_predictor import run_ml_analytics
from src.common.notifications import (
    dag_failure_callback,
    send_alert,
    task_failure_callback,
    task_retry_callback,
)
from src.common.telemetry import write_run_telemetry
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
        raise ValueError("SIMULATED FAILURE: Validasi kontrak data sengaja digagalkan!")

    inject_probes = (
        Variable.get("inject_dq_probes", default_var="false").lower() == "true"
    )
    _, _, summary = validate_and_quarantine(inject_probe_anomalies=inject_probes)
    return summary


def task_transform_polars(**context):
    q_summary = context["ti"].xcom_pull(task_ids="validate_data_contract") or {}

    valid_df, _, _ = validate_and_quarantine(
        inject_probe_anomalies=False, write_outputs=False
    )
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
    return {
        "ml_r2": ml_summary["random_forest_regressor"]["r2"],
        "anomalies_detected": ml_summary["anomaly_detection"]["anomalies_detected"],
        "ml_stats": ml_summary,
        "charts": charts,
    }


def task_evaluate_sla(**context):
    ti = context["ti"]
    started_iso = ti.xcom_pull(
        task_ids="extract_openmeteo_api", key="pipeline_started_at"
    )
    ingest_stats = ti.xcom_pull(task_ids="extract_openmeteo_api") or None
    q_summary = ti.xcom_pull(task_ids="validate_data_contract") or {}
    transform_res = ti.xcom_pull(task_ids="transform_and_feature_engineering") or {}
    dw_stats = ti.xcom_pull(task_ids="load_duckdb_star_schema") or {}
    ml_res = ti.xcom_pull(task_ids="train_ml_and_detect_anomalies") or {}

    end_dt = datetime.now(timezone.utc)
    start_dt = datetime.fromisoformat(started_iso) if started_iso else end_dt
    duration_s = round((end_dt - start_dt).total_seconds(), 2)

    metrics, _ = write_run_telemetry(
        run_id=ti.run_id,
        duration_s=duration_s,
        q_summary=q_summary,
        dw_stats=dw_stats,
        ingest_stats=ingest_stats,
        bench_stats=transform_res.get("benchmark"),
        ml_stats=ml_res.get("ml_stats"),
        chart_paths=ml_res.get("charts"),
        impact_report=transform_res.get("impact"),
        dag_id=context["dag"].dag_id,
        ended_dt=end_dt,
    )
    if metrics["quarantine_alert"] or metrics["duration_alert"]:
        q_rate = metrics["quarantine_rate_pct"]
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
    tags=["data-engineering", "airquality", "duckdb", "ml"],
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
