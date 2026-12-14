"""Runner CLI terpadu untuk pipeline end-to-end, SLA metrics, & failure demo."""

import argparse
import csv
import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

from src.analytics.eda_and_visualizations import generate_analytics_visualizations
from src.analytics.ml_aqi_predictor import run_ml_analytics
from src.common.config import (
    DURATION_THRESHOLD_SECONDS,
    LATEST_METRICS_JSON,
    LINEAGE_FILE,
    PROJECT_ROOT,
    QUARANTINE_THRESHOLD_PCT,
    RUN_HISTORY_CSV,
    ensure_directories,
)
from src.common.notifications import send_alert
from src.ingestion.openmeteo_ingestor import ingest_openmeteo_data
from src.modeling.warehouse_loader import load_star_schema
from src.transformation.transform_weather_aq import (
    benchmark_polars_vs_pandas,
    transform_airquality_data,
)
from src.validation.quarantine import validate_and_quarantine

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] [%(levelname)s] %(message)s",
)
logger = logging.getLogger("airquality_pipeline")


def _to_repo_rel_path(path_value):
    """Mengubah path absolut lokal menjadi path relatif POSIX terhadap root repo."""
    try:
        return Path(path_value).resolve().relative_to(PROJECT_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path_value)


def _append_run_history(run_id, status, duration_s, total_rows, quarantine_rows):
    exists = RUN_HISTORY_CSV.exists()
    with RUN_HISTORY_CSV.open("a", newline="", encoding="utf-8") as fh:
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
                round(duration_s, 3),
                total_rows,
                quarantine_rows,
            ]
        )


def _compute_failure_rate():
    if not RUN_HISTORY_CSV.exists():
        return {"total_runs": 0, "failed_runs": 0, "failure_rate_pct": 0.0}
    with RUN_HISTORY_CSV.open("r", newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    total = len(rows)
    failed = sum(1 for r in rows if r["status"].lower() == "failed")
    rate = round(failed / total * 100, 2) if total else 0.0
    return {"total_runs": total, "failed_runs": failed, "failure_rate_pct": rate}


def run_pipeline(
    sample_mode=False,
    inject_probes=False,
    simulate_failure=False,
    use_watermark=True,
    skip_visuals=False,
):
    """Menjalankan seluruh tahap ETL -> Star Schema -> ML -> SLA Metrics & Lineage."""
    ensure_directories()
    started_dt = datetime.now(timezone.utc)
    run_id = f"manual__{started_dt.strftime('%Y%m%dT%H%M%SZ')}"

    try:
        logger.info(
            "[STAGE 1/6] Ingestion Open-Meteo (sample=%s, watermark=%s)",
            sample_mode,
            use_watermark,
        )
        ingest_stats = ingest_openmeteo_data(
            use_watermark=use_watermark,
            sample_mode=sample_mode,
        )

        logger.info("[STAGE 2/6] Validation & Quarantine Gate")
        env_fail = os.getenv("SIMULATE_FAILURE", "false").lower() == "true"
        if simulate_failure or env_fail:
            raise ValueError("SIMULATED FAILURE: Data quality gate sengaja digagalkan!")

        valid_df, _, q_summary = validate_and_quarantine(
            inject_probe_anomalies=inject_probes
        )

        logger.info("[STAGE 3/6] Polars Transformation & Benchmark")
        processed_df, impact = transform_airquality_data(
            valid_df,
            raw_joined_count=q_summary["total_merged_records"],
            quarantine_count=q_summary["quarantined_records"],
        )
        scale = 10 if not sample_mode else 5
        bench_stats = benchmark_polars_vs_pandas(processed_df, scale_factor=scale)

        logger.info("[STAGE 4/6] DuckDB Star Schema Idempotent Load & Assertions")
        dw_stats = load_star_schema(processed_df)

        logger.info("[STAGE 5/6] ML Prediction (t+1h) & IsolationForest Anomaly")
        ml_stats = run_ml_analytics()

        chart_paths = []
        if not skip_visuals:
            logger.info("[STAGE 6/6] Generating EDA & ML Visualizations")
            chart_paths = generate_analytics_visualizations()

        ended_dt = datetime.now(timezone.utc)
        duration_s = round((ended_dt - started_dt).total_seconds(), 3)
        _append_run_history(
            run_id,
            "success",
            duration_s,
            dw_stats["fact_rows"],
            q_summary["quarantined_records"],
        )
        health = _compute_failure_rate()

        duration_alert = duration_s > DURATION_THRESHOLD_SECONDS
        quarantine_alert = q_summary["quarantine_rate_pct"] > QUARANTINE_THRESHOLD_PCT
        if duration_alert or quarantine_alert:
            q_pct = q_summary["quarantine_rate_pct"]
            send_alert(
                f"Run `{run_id}` SLA warning: duration={duration_s}s, q={q_pct}%",
                severity="WARNING",
            )

        metrics_payload = {
            "run_id": run_id,
            "status": "SUCCESS",
            "measured_at_utc": ended_dt.isoformat(),
            "execution_duration_seconds": duration_s,
            "duration_threshold_seconds": DURATION_THRESHOLD_SECONDS,
            "duration_alert": duration_alert,
            "quarantine_rate_pct": q_summary["quarantine_rate_pct"],
            "quarantine_threshold_pct": QUARANTINE_THRESHOLD_PCT,
            "quarantine_alert": quarantine_alert,
            "historical_health": health,
            "ingest_summary": ingest_stats,
            "warehouse_rows": dw_stats["fact_rows"],
            "benchmark_speedup": bench_stats["speedup_polars_lazy_vs_pandas"],
            "ml_r2": ml_stats["random_forest_regressor"]["r2"],
            "anomalies_detected": ml_stats["anomaly_detection"]["anomalies_detected"],
        }
        LATEST_METRICS_JSON.write_text(
            json.dumps(metrics_payload, indent=2), encoding="utf-8"
        )

        lineage = {
            "run_id": run_id,
            "timestamp_utc": ended_dt.isoformat(),
            "upstream_sources": [
                "https://air-quality-api.open-meteo.com/v1/air-quality",
                "https://archive-api.open-meteo.com/v1/archive",
            ],
            "pipeline_flow": [
                "raw/aq_raw.parquet + raw/weather_raw.parquet",
                "quarantine/quarantined_records.parquet",
                "processed/cleaned_merged_airquality.parquet",
                "warehouse/airquality_dw.duckdb (fact_air_quality_hourly)",
                "metrics/ml_evaluation.json & reports/figures/*.png",
            ],
            "outputs_generated": {
                "warehouse": _to_repo_rel_path(dw_stats["db_path"]),
                "charts": [_to_repo_rel_path(p) for p in chart_paths],
                "impact_report": impact,
            },
        }
        LINEAGE_FILE.write_text(json.dumps(lineage, indent=2), encoding="utf-8")
        logger.info(
            "Pipeline selesai dalam %.2fs (%s rows).", duration_s, dw_stats["fact_rows"]
        )
        return metrics_payload

    except Exception as exc:
        ended_dt = datetime.now(timezone.utc)
        duration_s = round((ended_dt - started_dt).total_seconds(), 3)
        _append_run_history(run_id, "failed", duration_s, 0, 0)
        send_alert(
            f"Pipeline run `{run_id}` FAILED pada tahap eksekusi.\nError: `{exc}`",
            severity="CRITICAL",
            metadata={"run_id": run_id, "event": "pipeline_failure"},
        )
        raise


def main():
    parser = argparse.ArgumentParser(
        description="Air Quality & Weather End-to-End Pipeline Runner"
    )
    parser.add_argument(
        "--sample-mode",
        action="store_true",
        help="Gunakan data/sample/*.csv tanpa memanggil API eksternal",
    )
    parser.add_argument(
        "--inject-probes",
        action="store_true",
        help="Sisipkan 3 record cacat untuk menguji karantina data",
    )
    parser.add_argument(
        "--simulate-failure",
        action="store_true",
        help="Picu kegagalan terkendali pada gate validasi",
    )
    parser.add_argument(
        "--no-watermark",
        action="store_true",
        help="Abaikan checkpoint watermark dan tarik ulang penuh",
    )
    parser.add_argument(
        "--skip-visuals", action="store_true", help="Lewati pembuatan grafik PNG"
    )
    args = parser.parse_args()

    res = run_pipeline(
        sample_mode=args.sample_mode,
        inject_probes=args.inject_probes,
        simulate_failure=args.simulate_failure,
        use_watermark=not args.no_watermark,
        skip_visuals=args.skip_visuals,
    )
    print(json.dumps(res, indent=2))


if __name__ == "__main__":
    main()
