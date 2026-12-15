"""Runner CLI terpadu untuk pipeline end-to-end, SLA metrics, & failure demo."""

import argparse
import json
import logging
import os
from datetime import datetime, timezone

from src.analytics.eda_and_visualizations import generate_analytics_visualizations
from src.analytics.ml_aqi_predictor import run_ml_analytics
from src.common.config import ensure_directories
from src.common.notifications import send_alert
from src.common.telemetry import append_run_history, write_run_telemetry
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
        metrics_payload, _ = write_run_telemetry(
            run_id=run_id,
            duration_s=duration_s,
            q_summary=q_summary,
            dw_stats=dw_stats,
            ingest_stats=ingest_stats,
            bench_stats=bench_stats,
            ml_stats=ml_stats,
            chart_paths=chart_paths,
            impact_report=impact,
            ended_dt=ended_dt,
        )

        if metrics_payload["duration_alert"] or metrics_payload["quarantine_alert"]:
            q_pct = q_summary["quarantine_rate_pct"]
            send_alert(
                f"Run `{run_id}` SLA warning: duration={duration_s}s, q={q_pct}%",
                severity="WARNING",
            )
        logger.info(
            "Pipeline selesai dalam %.2fs (%s rows).", duration_s, dw_stats["fact_rows"]
        )
        return metrics_payload

    except Exception as exc:
        ended_dt = datetime.now(timezone.utc)
        duration_s = round((ended_dt - started_dt).total_seconds(), 3)
        append_run_history(run_id, "failed", duration_s, 0, 0)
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
