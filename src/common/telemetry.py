"""Helper terpadu untuk mencatat run history, SLA metrics, dan data lineage."""

import csv
import json
from datetime import datetime, timezone
from pathlib import Path

from src.common.config import (
    AQ_API_URL,
    DUCKDB_PATH,
    DURATION_THRESHOLD_SECONDS,
    LATEST_METRICS_JSON,
    LINEAGE_FILE,
    PROJECT_ROOT,
    QUARANTINE_THRESHOLD_PCT,
    RUN_HISTORY_CSV,
    WEATHER_API_URL,
    ensure_directories,
)

PIPELINE_FLOW = [
    "raw/aq_raw.parquet + raw/weather_raw.parquet",
    "quarantine/quarantined_records.parquet",
    "processed/cleaned_merged_airquality.parquet",
    "warehouse/airquality_dw.duckdb (fact_air_quality_hourly)",
    "metrics/ml_evaluation.json & reports/figures/*.png",
]

UPSTREAM_SOURCES = [AQ_API_URL, WEATHER_API_URL]


def to_repo_rel_path(path_value):
    """Mengubah path absolut lokal menjadi path relatif POSIX terhadap root repo."""
    try:
        return Path(path_value).resolve().relative_to(PROJECT_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path_value)


def append_run_history(
    run_id,
    status,
    duration_s,
    total_rows,
    quarantine_rows,
    csv_path=None,
):
    """Menambahkan satu baris riwayat eksekusi ke run_history.csv."""
    csv_path = Path(csv_path or RUN_HISTORY_CSV)
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    exists = csv_path.exists()
    with csv_path.open("a", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        if not exists:
            writer.writerow(
                [
                    "run_id",
                    "timestamp_utc",
                    "status",
                    "duration_seconds",
                    "total_rows",
                    "quarantine_rows",
                ]
            )
        writer.writerow(
            [
                run_id,
                datetime.now(timezone.utc).isoformat(),
                status,
                round(float(duration_s), 3),
                int(total_rows),
                int(quarantine_rows),
            ]
        )


def compute_failure_rate(csv_path=None):
    """Menghitung total eksekusi dan persentase kegagalan dari run_history.csv."""
    csv_path = Path(csv_path or RUN_HISTORY_CSV)
    if not csv_path.exists():
        return {"total_runs": 0, "failed_runs": 0, "failure_rate_pct": 0.0}
    with csv_path.open("r", newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    total = len(rows)
    failed = sum(1 for r in rows if r.get("status", "").lower() == "failed")
    rate = round(failed / total * 100, 2) if total else 0.0
    return {"total_runs": total, "failed_runs": failed, "failure_rate_pct": rate}


def write_run_telemetry(
    run_id,
    duration_s,
    q_summary,
    dw_stats,
    ingest_stats=None,
    bench_stats=None,
    ml_stats=None,
    chart_paths=None,
    impact_report=None,
    dag_id=None,
    ended_dt=None,
):
    """Menulis run_history.csv, latest_metrics.json, dan lineage_manifest.json."""
    ensure_directories()
    ended_dt = ended_dt or datetime.now(timezone.utc)
    warehouse_rows = int((dw_stats or {}).get("fact_rows", 0))
    quarantined_rows = int((q_summary or {}).get("quarantined_records", 0))
    q_rate = float((q_summary or {}).get("quarantine_rate_pct", 0.0))

    append_run_history(run_id, "success", duration_s, warehouse_rows, quarantined_rows)
    health = compute_failure_rate()

    duration_alert = float(duration_s) > DURATION_THRESHOLD_SECONDS
    quarantine_alert = q_rate > QUARANTINE_THRESHOLD_PCT
    status = "WARNING" if (duration_alert or quarantine_alert) else "SUCCESS"

    metrics_payload = {
        "run_id": run_id,
        "status": status,
        "measured_at_utc": ended_dt.isoformat(),
        "execution_duration_seconds": round(float(duration_s), 3),
        "duration_threshold_seconds": DURATION_THRESHOLD_SECONDS,
        "duration_alert": duration_alert,
        "quarantine_rate_pct": q_rate,
        "quarantine_threshold_pct": QUARANTINE_THRESHOLD_PCT,
        "quarantine_alert": quarantine_alert,
        "historical_health": health,
        "warehouse_rows": warehouse_rows,
    }
    if dag_id:
        metrics_payload["dag_id"] = dag_id
    if ingest_stats is not None:
        metrics_payload["ingest_summary"] = ingest_stats
    if bench_stats is not None and "speedup_polars_lazy_vs_pandas" in bench_stats:
        metrics_payload["benchmark_speedup"] = bench_stats[
            "speedup_polars_lazy_vs_pandas"
        ]
    if ml_stats is not None:
        rf = ml_stats.get("random_forest_regressor", {})
        anom = ml_stats.get("anomaly_detection", {})
        if "r2" in rf:
            metrics_payload["ml_r2"] = rf["r2"]
        if "anomalies_detected" in anom:
            metrics_payload["anomalies_detected"] = anom["anomalies_detected"]

    LATEST_METRICS_JSON.write_text(
        json.dumps(metrics_payload, indent=2), encoding="utf-8"
    )

    lineage_payload = {
        "run_id": run_id,
        "timestamp_utc": ended_dt.isoformat(),
        "upstream_sources": UPSTREAM_SOURCES,
        "pipeline_flow": PIPELINE_FLOW,
        "outputs_generated": {
            "warehouse": to_repo_rel_path((dw_stats or {}).get("db_path", DUCKDB_PATH)),
            "charts": [to_repo_rel_path(p) for p in (chart_paths or [])],
            "impact_report": impact_report or {},
        },
    }
    if dag_id:
        lineage_payload["dag_id"] = dag_id

    LINEAGE_FILE.write_text(json.dumps(lineage_payload, indent=2), encoding="utf-8")
    return metrics_payload, lineage_payload
