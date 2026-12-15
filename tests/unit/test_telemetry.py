"""Unit tests untuk helper telemetri terpadu dan fallback status dashboard."""

import json

import src.common.telemetry as telemetry
from dashboard.app import _resolve_pipeline_status


def test_resolve_pipeline_status_handles_airflow_partial_payload():
    assert _resolve_pipeline_status({"status": "SUCCESS"}) == "SUCCESS"
    assert _resolve_pipeline_status({"status": "failed"}) == "FAILED"
    assert (
        _resolve_pipeline_status({"warehouse_rows": 10920, "quarantine_alert": False})
        == "SUCCESS"
    )
    assert (
        _resolve_pipeline_status({"warehouse_rows": 10920, "quarantine_alert": True})
        == "WARNING"
    )
    assert _resolve_pipeline_status({}) == "-"


def test_write_run_telemetry_writes_status_and_relative_lineage(tmp_path, monkeypatch):
    metrics_path = tmp_path / "latest_metrics.json"
    lineage_path = tmp_path / "lineage_manifest.json"
    history_path = tmp_path / "run_history.csv"

    monkeypatch.setattr(telemetry, "ensure_directories", lambda: None)
    monkeypatch.setattr(telemetry, "LATEST_METRICS_JSON", metrics_path)
    monkeypatch.setattr(telemetry, "LINEAGE_FILE", lineage_path)
    monkeypatch.setattr(telemetry, "RUN_HISTORY_CSV", history_path)

    metrics, lineage = telemetry.write_run_telemetry(
        run_id="scheduled__2026-12-14T00:00:00+00:00",
        duration_s=12.5,
        q_summary={"quarantined_records": 0, "quarantine_rate_pct": 0.0},
        dw_stats={"fact_rows": 10920, "db_path": telemetry.DUCKDB_PATH},
        chart_paths=[telemetry.PROJECT_ROOT / "reports/figures/fig1.png"],
        dag_id="airquality_end_to_end_pipeline",
    )

    assert metrics["status"] == "SUCCESS"
    assert metrics["historical_health"]["total_runs"] == 1
    assert lineage["pipeline_flow"] == telemetry.PIPELINE_FLOW
    assert (
        lineage["outputs_generated"]["warehouse"]
        == "data/warehouse/airquality_dw.duckdb"
    )
    assert lineage["outputs_generated"]["charts"] == ["reports/figures/fig1.png"]

    written_metrics = json.loads(metrics_path.read_text(encoding="utf-8"))
    assert written_metrics["status"] == "SUCCESS"
