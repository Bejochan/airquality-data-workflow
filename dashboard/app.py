"""Dashboard Interaktif Streamlit untuk Demo Proyek Akhir Data Processing Workflow."""

import json
import sys
from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.common.config import (  # noqa: E402
    ALERT_LOG_JSONL,
    BENCHMARK_JSON,
    CLEANING_IMPACT_JSON,
    DUCKDB_PATH,
    LATEST_METRICS_JSON,
    LINEAGE_FILE,
    ML_RESULTS_JSON,
    QUARANTINE_PARQUET,
    QUARANTINE_SUMMARY_JSON,
    RUN_HISTORY_CSV,
)

st.set_page_config(
    page_title="Air Quality & Weather Data Pipeline — Adnan Oktar",
    layout="wide",
)


def _read_json(path):
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


st.title("Air Quality & Meteorological Data Processing Workflow")
st.caption(
    "Adnan Oktar (3324600039) | Open-Meteo -> Pydantic -> Polars -> DuckDB -> ML"
)

if not DUCKDB_PATH.exists():
    st.error(
        "Database warehouse belum tersedia. Jalankan python -m src.pipeline_runner."
    )
    st.stop()

con = duckdb.connect(str(DUCKDB_PATH), read_only=True)
try:
    df_fact = con.execute(
        """
        SELECT f.observation_time, c.city_name, d.full_date, d.is_weekend,
               a.category_name, f.hour_of_day, f.pm2_5, f.pm10, f.us_aqi,
               f.temperature_2m, f.relative_humidity_2m, f.precipitation,
               f.wind_speed_10m, f.predicted_pm2_5, f.anomaly_score, f.is_anomaly
        FROM fact_air_quality_hourly f
        JOIN dim_city c ON f.city_id = c.city_id
        JOIN dim_date d ON f.date_id = d.date_id
        JOIN dim_aqi_category a ON f.aqi_category_id = a.aqi_category_id
        ORDER BY f.observation_time
        """
    ).fetchdf()
finally:
    con.close()

metrics = _read_json(LATEST_METRICS_JSON)
ml_eval = _read_json(ML_RESULTS_JSON)
q_summary = _read_json(QUARANTINE_SUMMARY_JSON)
impact = _read_json(CLEANING_IMPACT_JSON)
bench = _read_json(BENCHMARK_JSON)
lineage = _read_json(LINEAGE_FILE)

tab1, tab2, tab3, tab4 = st.tabs(
    [
        "1. Exploratory Data Analysis & Star Schema",
        "2. ML Prediction & Anomaly Monitor",
        "3. Data Contract & Cleaning Impact",
        "4. Pipeline Health, SLA & Alerting",
    ]
)

with tab1:
    st.subheader("Perbandingan Kualitas Udara Antar Kota Indonesia")
    cities = sorted(df_fact["city_name"].unique().tolist())
    selected_cities = st.multiselect("Filter Kota", cities, default=cities)
    filtered = df_fact[df_fact["city_name"].isin(selected_cities)]

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Total Observasi (Jam)", f"{len(filtered):,}")
    c2.metric("Rata-rata PM2.5", f"{filtered['pm2_5'].mean():.2f} ug/m3")
    c3.metric("Rata-rata US AQI", f"{filtered['us_aqi'].mean():.1f}")
    unhealthy_hrs = int((filtered["us_aqi"] > 100).sum())
    c4.metric("Jam Tidak Sehat (AQI > 100)", f"{unhealthy_hrs:,}")

    city_agg = (
        filtered.groupby("city_name", as_index=False)
        .agg(
            avg_pm2_5=("pm2_5", "mean"),
            max_pm2_5=("pm2_5", "max"),
            avg_us_aqi=("us_aqi", "mean"),
            unhealthy_hours=("us_aqi", lambda s: int((s > 100).sum())),
        )
        .sort_values("avg_pm2_5", ascending=False)
    )
    st.dataframe(city_agg, use_container_width=True)

    daily_trend = (
        filtered.groupby(["full_date", "city_name"], as_index=False)["pm2_5"]
        .mean()
        .pivot(index="full_date", columns="city_name", values="pm2_5")
    )
    st.line_chart(daily_trend)

with tab2:
    st.subheader("Evaluasi Random Forest (PM2.5 t+1h) & IsolationForest")
    if ml_eval:
        rf = ml_eval.get("random_forest_regressor", {})
        base = ml_eval.get("baseline_persistence", {})
        anom = ml_eval.get("anomaly_detection", {})
        m1, m2, m3, m4 = st.columns(4)
        m1.metric(
            "RF RMSE (t+1h)",
            f"{rf.get('rmse', 0)} ug/m3",
            delta=f"vs Baseline {base.get('rmse', 0)}",
        )
        m2.metric("RF MAE (t+1h)", f"{rf.get('mae', 0)} ug/m3")
        m3.metric("RF R-Squared", f"{rf.get('r2', 0)}")
        anom_cnt = anom.get("anomalies_detected", 0)
        anom_pct = anom.get("anomaly_pct", 0)
        m4.metric("Anomali Terdeteksi", f"{anom_cnt} ({anom_pct}%)")

        st.markdown("**Top Fitur Terpenting Model Prediksi**")
        feat_df = pd.DataFrame(ml_eval.get("feature_importances", []))
        if not feat_df.empty:
            st.bar_chart(feat_df.set_index("feature"))

        st.markdown("**Sampel Observasi Anomali Ekstrem (IsolationForest)**")
        anom_df = pd.DataFrame(anom.get("top_anomalies", []))
        st.dataframe(anom_df, use_container_width=True)

with tab3:
    st.subheader("Validasi Kontrak Data, Karantina & Dampak Cleaning")
    k1, k2, k3 = st.columns(3)
    k1.metric("Record Masuk Validasi", f"{q_summary.get('total_merged_records', 0):,}")
    k2.metric("Lolos Validasi", f"{q_summary.get('valid_records', 0):,}")
    k3.metric("Dikarantina (Invalid)", f"{q_summary.get('quarantined_records', 0):,}")

    st.json(impact)
    if QUARANTINE_PARQUET.exists():
        q_df = pd.read_parquet(QUARANTINE_PARQUET)
        st.markdown("**Isi Tabel Karantina (`quarantined_records.parquet`)**")
        if not q_df.empty:
            st.dataframe(q_df, use_container_width=True)
        else:
            st.info(
                "Tidak ada baris invalid pada run normal; uji dengan --inject-probes."
            )

    if bench:
        st.markdown("**Benchmark Transformasi: Pandas vs Polars**")
        st.json(bench)

with tab4:
    st.subheader("Observabilitas Pipeline, Lineage, Histori Run & Log Alerting")
    s1, s2, s3 = st.columns(3)
    s1.metric("Status Run Terbaru", metrics.get("status", "-"))
    s2.metric(
        "Durasi Eksekusi", f"{metrics.get('execution_duration_seconds', 0)} detik"
    )
    hist = metrics.get("historical_health", {})
    fail_pct = hist.get("failure_rate_pct", 0)
    s3.metric("Failure Rate Histori", f"{fail_pct}%")

    if RUN_HISTORY_CSV.exists():
        st.markdown("**Riwayat Eksekusi Pipeline (`run_history.csv`)**")
        st.dataframe(pd.read_csv(RUN_HISTORY_CSV), use_container_width=True)

    if ALERT_LOG_JSONL.exists():
        st.markdown("**Log Notifikasi & Alerting (`alert_history.jsonl`)**")
        raw_lines = ALERT_LOG_JSONL.read_text(encoding="utf-8").splitlines()
        alerts = [json.loads(line) for line in raw_lines if line.strip()]
        st.dataframe(pd.DataFrame(alerts), use_container_width=True)

    st.markdown("**Data Lineage Manifest**")
    st.json(lineage)
