"""Dashboard Operasional Streamlit Kualitas Udara & Observabilitas Pipeline."""

import json
import sys
from pathlib import Path

import altair as alt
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
    PROCESSED_DIR,
    QUARANTINE_PARQUET,
    QUARANTINE_SUMMARY_JSON,
    RUN_HISTORY_CSV,
)
from src.common.telemetry import (  # noqa: E402
    PIPELINE_FLOW,
    compute_failure_rate,
)

ACCENT_TEAL = "#0F766E"
NEUTRAL_SLATE = "#64748B"
ALERT_RED = "#B91C1C"
WARN_AMBER = "#B45309"
CITY_PALETTE = ["#0F766E", "#0284C7", "#475569", "#B45309", "#B91C1C"]

st.set_page_config(
    page_title="Pemantauan Kualitas Udara & Data Processing Workflow",
    layout="wide",
)


def _inject_operational_styles():
    """Menerapkan gaya operasional ringan (angka tabular, border halus, kontras AA)."""
    st.markdown(
        """
        <style>
        .block-container {
            padding-top: 1.5rem;
            padding-bottom: 2rem;
            max-width: 1220px;
        }
        h1 {
            font-size: 1.75rem !important;
            line-height: 1.25 !important;
            letter-spacing: -0.015em;
        }
        h2 {
            font-size: 1.25rem !important;
            line-height: 1.3 !important;
            margin-top: 0.25rem !important;
        }
        [data-testid="stMetric"] {
            background-color: #FFFFFF;
            border: 1px solid #CBD5E1;
            border-radius: 6px;
            padding: 0.75rem 1rem;
        }
        [data-testid="stMetricValue"] {
            font-size: 1.65rem !important;
            font-variant-numeric: tabular-nums;
        }
        [data-testid="stDataFrame"] {
            font-variant-numeric: tabular-nums;
        }
        .context-strip {
            display: flex;
            flex-wrap: wrap;
            gap: 0.75rem 1.5rem;
            align-items: center;
            background-color: #F1F5F9;
            border: 1px solid #CBD5E1;
            border-radius: 6px;
            padding: 0.65rem 1rem;
            margin-bottom: 1rem;
            color: #334155;
            font-size: 0.9rem;
        }
        .status-badge {
            display: inline-block;
            padding: 0.15rem 0.6rem;
            border-radius: 4px;
            font-weight: 600;
            font-size: 0.82rem;
            letter-spacing: 0.02em;
        }
        .status-ok {
            background-color: #F0FDF4; color: #166534; border: 1px solid #BBF7D0;
        }
        .status-warn {
            background-color: #FFFBEB; color: #92400E; border: 1px solid #FDE68A;
        }
        .status-err {
            background-color: #FEF2F2; color: #991B1B; border: 1px solid #FECACA;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


def _read_json(path):
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def _style_chart(chart, height=300):
    """Menyeragamkan tipografi, warna label, dan grid grafik Altair sesuai DESIGN.md."""
    return (
        chart.properties(height=height)
        .configure_view(strokeWidth=0, fill="#FFFFFF")
        .configure_axis(
            labelColor="#475569",
            titleColor="#0F172A",
            titleFontSize=12,
            labelFontSize=11,
            gridColor="#E2E8F0",
            domainColor="#CBD5E1",
            tickColor="#CBD5E1",
        )
        .configure_legend(labelColor="#334155", titleColor="#0F172A")
    )


def _load_warehouse_fact():
    con = duckdb.connect(str(DUCKDB_PATH), read_only=True)
    try:
        return con.execute(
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


def _render_status_badge(status_text):
    upper = str(status_text or "-").upper()
    if upper == "SUCCESS":
        cls = "status-ok"
    elif upper in {"WARNING", "UP_FOR_RETRY"}:
        cls = "status-warn"
    else:
        cls = "status-err"
    return f'<span class="status-badge {cls}">{upper}</span>'


def _resolve_pipeline_status(metrics):
    if metrics.get("status"):
        return str(metrics["status"]).upper()
    if metrics.get("quarantine_alert") or metrics.get("duration_alert"):
        return "WARNING"
    if metrics.get("warehouse_rows", 0) > 0:
        return "SUCCESS"
    return "-"


def _resolve_historical_health(metrics):
    hist = metrics.get("historical_health")
    if isinstance(hist, dict) and hist:
        return hist
    return compute_failure_rate()


def _render_eda_tab(df_fact):
    st.header("Perbandingan Kualitas Udara Antar Kota Indonesia")
    cities = sorted(df_fact["city_name"].unique().tolist())
    selected_cities = st.multiselect("Filter Kota", cities, default=cities)
    filtered = df_fact[df_fact["city_name"].isin(selected_cities)]

    if filtered.empty:
        st.info("Pilih minimal satu kota untuk menampilkan ringkasan dan grafik.")
        return

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Total Observasi (Jam)", f"{len(filtered):,}")
    c2.metric("Rata-rata PM2.5", f"{filtered['pm2_5'].mean():.2f} ug/m3")
    c3.metric("Rata-rata US AQI", f"{filtered['us_aqi'].mean():.1f}")
    unhealthy_hrs = int((filtered["us_aqi"] > 100).sum())
    unhealthy_pct = unhealthy_hrs / len(filtered) * 100.0
    c4.metric(f"Jam AQI > 100 ({unhealthy_pct:.1f}%)", f"{unhealthy_hrs:,}")

    city_agg = (
        filtered.groupby("city_name", as_index=False)
        .agg(
            avg_pm2_5=("pm2_5", "mean"),
            max_pm2_5=("pm2_5", "max"),
            avg_us_aqi=("us_aqi", "mean"),
            unhealthy_hours=("us_aqi", lambda s: int((s > 100).sum())),
        )
        .sort_values("avg_pm2_5", ascending=False)
        .reset_index(drop=True)
    )
    top_city = city_agg.iloc[0]["city_name"]
    city_agg["highlight"] = city_agg["city_name"].apply(
        lambda c: "Tertinggi" if c == top_city else "Kota Lain"
    )

    col_bar, col_tbl = st.columns([1.0, 1.15])
    with col_bar:
        st.markdown("**Rata-rata PM2.5 per Kota (ug/m3)**")
        max_x = max(110.0, float(city_agg["avg_pm2_5"].max()) * 1.16)
        bars = (
            alt.Chart(city_agg)
            .mark_bar(cornerRadiusTopRight=3, cornerRadiusBottomRight=3, size=24)
            .encode(
                x=alt.X(
                    "avg_pm2_5:Q",
                    title="Rata-rata PM2.5 (ug/m3)",
                    scale=alt.Scale(domain=[0, max_x]),
                ),
                y=alt.Y("city_name:N", sort="-x", title=None),
                color=alt.Color(
                    "highlight:N",
                    scale=alt.Scale(
                        domain=["Tertinggi", "Kota Lain"],
                        range=[ACCENT_TEAL, NEUTRAL_SLATE],
                    ),
                    legend=None,
                ),
                tooltip=[
                    alt.Tooltip("city_name:N", title="Kota"),
                    alt.Tooltip("avg_pm2_5:Q", title="Rata-rata PM2.5", format=".2f"),
                    alt.Tooltip("max_pm2_5:Q", title="Maks PM2.5", format=".1f"),
                    alt.Tooltip("avg_us_aqi:Q", title="Rata-rata AQI", format=".1f"),
                ],
            )
        )
        labels = (
            alt.Chart(city_agg)
            .mark_text(
                align="left", baseline="middle", dx=5, color="#0F172A", fontSize=11
            )
            .encode(
                x=alt.X("avg_pm2_5:Q"),
                y=alt.Y("city_name:N", sort="-x"),
                text=alt.Text("avg_pm2_5:Q", format=".2f"),
            )
        )
        st.altair_chart(
            _style_chart(bars + labels, height=250), use_container_width=True
        )

    with col_tbl:
        st.markdown("**Tabel Peringkat Kualitas Udara (ug/m3)**")
        display_city = city_agg[
            ["city_name", "avg_pm2_5", "max_pm2_5", "avg_us_aqi", "unhealthy_hours"]
        ].rename(
            columns={
                "city_name": "Kota",
                "avg_pm2_5": "Mean PM2.5",
                "max_pm2_5": "Maks PM2.5",
                "avg_us_aqi": "Mean AQI",
                "unhealthy_hours": "Jam >100",
            }
        )
        st.dataframe(
            display_city.style.format(
                {
                    "Mean PM2.5": "{:.2f}",
                    "Maks PM2.5": "{:.1f}",
                    "Mean AQI": "{:.1f}",
                    "Jam >100": "{:,}",
                }
            ),
            width="stretch",
            hide_index=True,
        )

    st.markdown("**Tren Rata-rata Harian PM2.5 per Kota (ug/m3)**")
    daily_df = (
        filtered.groupby(["full_date", "city_name"], as_index=False)["pm2_5"]
        .mean()
        .assign(full_date=lambda d: pd.to_datetime(d["full_date"]))
    )
    trend_chart = (
        alt.Chart(daily_df)
        .mark_line(strokeWidth=2.0)
        .encode(
            x=alt.X("full_date:T", title="Tanggal Pengamatan"),
            y=alt.Y(
                "pm2_5:Q", title="PM2.5 Harian (ug/m3)", scale=alt.Scale(zero=True)
            ),
            color=alt.Color(
                "city_name:N",
                title="Kota",
                scale=alt.Scale(domain=cities, range=CITY_PALETTE[: len(cities)]),
            ),
            tooltip=[
                alt.Tooltip("full_date:T", title="Tanggal", format="%Y-%m-%d"),
                alt.Tooltip("city_name:N", title="Kota"),
                alt.Tooltip("pm2_5:Q", title="PM2.5 (ug/m3)", format=".2f"),
            ],
        )
    )
    st.altair_chart(_style_chart(trend_chart, height=320), use_container_width=True)


def _render_ml_tab(df_fact, ml_eval):
    st.header("Evaluasi Random Forest (PM2.5 t+1h) & Deteksi Anomali")
    if not ml_eval:
        st.info(
            "Hasil evaluasi ML belum tersedia. "
            "Jalankan python -m src.pipeline_runner."
        )
        return

    rf = ml_eval.get("random_forest_regressor", {})
    base = ml_eval.get("baseline_persistence", {})
    anom = ml_eval.get("anomaly_detection", {})

    m1, m2, m3, m4 = st.columns(4)
    rmse_delta = round(float(rf.get("rmse", 0)) - float(base.get("rmse", 0)), 3)
    m1.metric(
        "RF RMSE (t+1h)",
        f"{rf.get('rmse', 0):.3f} ug/m3",
        delta=f"{rmse_delta:.3f} vs Baseline",
        delta_color="inverse",
    )
    m2.metric("RF MAE (t+1h)", f"{rf.get('mae', 0):.3f} ug/m3")
    m3.metric("RF R-Squared", f"{rf.get('r2', 0):.4f}")
    anom_cnt = anom.get("anomalies_detected", 0)
    anom_pct = anom.get("anomaly_pct", 0)
    m4.metric("Anomali IsolationForest", f"{anom_cnt:,} ({anom_pct}%)")

    pred_path = PROCESSED_DIR / "ml_test_predictions.parquet"
    if pred_path.exists():
        pred_df = pd.read_parquet(pred_path)
        avail_cities = sorted(pred_df["city_name"].unique().tolist())
        if avail_cities:
            ctrl_col1, ctrl_col2 = st.columns([1.0, 2.0])
            default_idx = (
                avail_cities.index("Jakarta") if "Jakarta" in avail_cities else 0
            )
            chosen_city = ctrl_col1.selectbox(
                "Kota Evaluasi Test Set", avail_cities, index=default_idx
            )
            city_pred = pred_df[pred_df["city_name"] == chosen_city].copy()
            city_pred["observation_time"] = pd.to_datetime(
                city_pred["observation_time"]
            )
            city_pred = city_pred.sort_values("observation_time")

            max_hours = min(240, len(city_pred))
            if max_hours > 48:
                hours_limit = ctrl_col2.slider(
                    "Jumlah Jam Uji Terakhir",
                    min_value=48,
                    max_value=max_hours,
                    value=min(120, max_hours),
                    step=24,
                )
            else:
                hours_limit = len(city_pred)

            series_df = city_pred.tail(hours_limit).melt(
                id_vars=["observation_time"],
                value_vars=["actual_next_1h", "predicted_next_1h"],
                var_name="Seri",
                value_name="pm2_5",
            )
            series_df["Seri"] = series_df["Seri"].map(
                {
                    "actual_next_1h": "Aktual (t+1h)",
                    "predicted_next_1h": "Prediksi Random Forest",
                }
            )
            st.markdown(
                f"**Perbandingan Aktual vs Prediksi PM2.5 "
                f"({chosen_city}, {hours_limit} Jam Uji)**"
            )
            pred_chart = (
                alt.Chart(series_df)
                .mark_line(strokeWidth=2.0)
                .encode(
                    x=alt.X("observation_time:T", title="Waktu Observasi"),
                    y=alt.Y("pm2_5:Q", title="PM2.5 (ug/m3)"),
                    color=alt.Color(
                        "Seri:N",
                        scale=alt.Scale(
                            domain=["Aktual (t+1h)", "Prediksi Random Forest"],
                            range=[NEUTRAL_SLATE, ACCENT_TEAL],
                        ),
                    ),
                    strokeDash=alt.StrokeDash(
                        "Seri:N",
                        scale=alt.Scale(
                            domain=["Aktual (t+1h)", "Prediksi Random Forest"],
                            range=[[1, 0], [5, 3]],
                        ),
                    ),
                    tooltip=[
                        alt.Tooltip(
                            "observation_time:T", title="Waktu", format="%Y-%m-%d %H:%M"
                        ),
                        alt.Tooltip("Seri:N", title="Seri"),
                        alt.Tooltip("pm2_5:Q", title="PM2.5 (ug/m3)", format=".2f"),
                    ],
                )
            )
            st.altair_chart(
                _style_chart(pred_chart, height=290), use_container_width=True
            )

    col_imp, col_scat = st.columns(2)
    with col_imp:
        st.markdown("**Top Fitur Prediktor Random Forest**")
        feat_df = pd.DataFrame(ml_eval.get("feature_importances", [])).head(8)
        if not feat_df.empty:
            imp_chart = (
                alt.Chart(feat_df)
                .mark_bar(color=ACCENT_TEAL, size=18)
                .encode(
                    x=alt.X(
                        "importance:Q",
                        title="Kontribusi Fitur",
                        scale=alt.Scale(domainMin=0),
                    ),
                    y=alt.Y("feature:N", sort="-x", title=None),
                    tooltip=[
                        alt.Tooltip("feature:N", title="Fitur"),
                        alt.Tooltip("importance:Q", title="Importance", format=".4f"),
                    ],
                )
            )
            st.altair_chart(
                _style_chart(imp_chart, height=280), use_container_width=True
            )

    with col_scat:
        st.markdown("**Sebaran Anomali: Kecepatan Angin vs PM2.5**")
        scat_src = df_fact[
            ["city_name", "observation_time", "wind_speed_10m", "pm2_5", "is_anomaly"]
        ].copy()
        if len(scat_src) > 3000:
            anom_only = scat_src[scat_src["is_anomaly"]]
            normal_sample = scat_src[~scat_src["is_anomaly"]].sample(
                n=2500, random_state=42
            )
            scat_src = pd.concat([normal_sample, anom_only], ignore_index=True)
        scat_src["Status"] = scat_src["is_anomaly"].map(
            {True: "Anomali", False: "Normal"}
        )
        scat_chart = (
            alt.Chart(scat_src)
            .mark_circle()
            .encode(
                x=alt.X("wind_speed_10m:Q", title="Kecepatan Angin 10m (km/h)"),
                y=alt.Y("pm2_5:Q", title="PM2.5 (ug/m3)"),
                color=alt.Color(
                    "Status:N",
                    scale=alt.Scale(
                        domain=["Normal", "Anomali"],
                        range=["#94A3B8", ALERT_RED],
                    ),
                ),
                opacity=alt.condition(
                    alt.datum.is_anomaly, alt.value(0.9), alt.value(0.35)
                ),
                size=alt.condition(alt.datum.is_anomaly, alt.value(48), alt.value(22)),
                tooltip=[
                    alt.Tooltip("city_name:N", title="Kota"),
                    alt.Tooltip(
                        "observation_time:T", title="Waktu", format="%Y-%m-%d %H:%M"
                    ),
                    alt.Tooltip("pm2_5:Q", title="PM2.5 (ug/m3)", format=".1f"),
                    alt.Tooltip("wind_speed_10m:Q", title="Angin (km/h)", format=".1f"),
                ],
            )
        )
        st.altair_chart(_style_chart(scat_chart, height=280), use_container_width=True)

    st.markdown("**10 Observasi Anomali Ekstrem (IsolationForest)**")
    anom_df = pd.DataFrame(anom.get("top_anomalies", []))
    if not anom_df.empty:
        anom_disp = anom_df.rename(
            columns={
                "city_name": "Kota",
                "observation_time": "Waktu Observasi",
                "pm2_5": "PM2.5 (ug/m3)",
                "pm10": "PM10 (ug/m3)",
                "us_aqi": "US AQI",
                "wind_speed_10m": "Angin (km/h)",
                "anomaly_score": "Skor Anomali",
            }
        )
        st.dataframe(anom_disp, width="stretch", hide_index=True)


def _render_quality_tab(q_summary, impact, bench):
    st.header("Validasi Kontrak Data, Karantina & Benchmark Transformasi")
    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Record Masuk Validasi", f"{q_summary.get('total_merged_records', 0):,}")
    k2.metric("Lolos Kontrak Pydantic", f"{q_summary.get('valid_records', 0):,}")
    k3.metric("Dikarantina (Invalid)", f"{q_summary.get('quarantined_records', 0):,}")
    k4.metric("Tingkat Karantina", f"{q_summary.get('quarantine_rate_pct', 0):.3f}%")

    col_imp, col_bench = st.columns(2)
    with col_imp:
        st.markdown("**Dampak Data Cleaning (Sebelum vs Sesudah)**")
        if impact:
            clean_tbl = pd.DataFrame(
                [
                    {
                        "Metrik": "Jumlah Baris Data",
                        "Sebelum Validasi/Cleaning": f"{impact.get('input_rows', 0):,}",
                        "Sesudah Pipeline": f"{impact.get('output_rows', 0):,}",
                    },
                    {
                        "Metrik": "Rata-rata PM2.5 (ug/m3)",
                        "Sebelum Validasi/Cleaning": (
                            f"{impact.get('pm2_5_mean_before', 0):.3f}"
                        ),
                        "Sesudah Pipeline": f"{impact.get('pm2_5_mean_after', 0):.3f}",
                    },
                    {
                        "Metrik": "Maksimum PM2.5 (ug/m3)",
                        "Sebelum Validasi/Cleaning": (
                            f"{impact.get('pm2_5_max_before', 0):.1f}"
                        ),
                        "Sesudah Pipeline": f"{impact.get('pm2_5_max_after', 0):.1f}",
                    },
                    {
                        "Metrik": "Sel Kosong (Null)",
                        "Sebelum Validasi/Cleaning": (
                            f"{impact.get('missing_cells_optional_before', 0):,}"
                        ),
                        "Sesudah Pipeline": f"{impact.get('missing_cells_after', 0):,}",
                    },
                ]
            )
            st.dataframe(clean_tbl, width="stretch", hide_index=True)
            if impact.get("impact_note"):
                st.caption(impact["impact_note"])

    with col_bench:
        st.markdown("**Benchmark Transformasi: Pandas vs Polars**")
        if bench:
            bench_rows = pd.DataFrame(
                [
                    {
                        "Engine": "Pandas Eager",
                        "Durasi (ms)": bench.get("pandas_eager_ms", 0),
                    },
                    {
                        "Engine": "Polars Eager",
                        "Durasi (ms)": bench.get("polars_eager_ms", 0),
                    },
                    {
                        "Engine": "Polars Lazy",
                        "Durasi (ms)": bench.get("polars_lazy_ms", 0),
                    },
                ]
            )
            bench_chart = (
                alt.Chart(bench_rows)
                .mark_bar(size=22)
                .encode(
                    x=alt.X(
                        "Durasi (ms):Q",
                        title="Waktu Eksekusi (ms, lebih kecil lebih cepat)",
                        scale=alt.Scale(domainMin=0),
                    ),
                    y=alt.Y("Engine:N", sort="-x", title=None),
                    color=alt.condition(
                        alt.datum.Engine == "Polars Lazy",
                        alt.value(ACCENT_TEAL),
                        alt.value(NEUTRAL_SLATE),
                    ),
                    tooltip=[
                        alt.Tooltip("Engine:N", title="Engine"),
                        alt.Tooltip("Durasi (ms):Q", format=".2f"),
                    ],
                )
            )
            st.altair_chart(
                _style_chart(bench_chart, height=180), use_container_width=True
            )
            speedup = bench.get("speedup_polars_lazy_vs_pandas", 0)
            st.caption(
                f"Skala uji: {bench.get('benchmark_rows', 0):,} baris | "
                f"Percepatan Polars Lazy vs Pandas: {speedup}x"
            )

    st.markdown("**Isi Tabel Karantina (`quarantined_records.parquet`)**")
    if QUARANTINE_PARQUET.exists():
        q_df = pd.read_parquet(QUARANTINE_PARQUET)
        if not q_df.empty:
            cols_pref = [
                c
                for c in [
                    "city_id",
                    "observation_time",
                    "rejection_reason",
                    "quarantined_at_utc",
                ]
                if c in q_df.columns
            ]
            q_disp = q_df[cols_pref].rename(
                columns={
                    "city_id": "Kode Kota",
                    "observation_time": "Waktu Observasi",
                    "rejection_reason": "Alasan Penolakan Kontrak",
                    "quarantined_at_utc": "Waktu Karantina (UTC)",
                }
            )
            st.dataframe(q_disp, width="stretch", hide_index=True)
        else:
            st.info(
                "Tidak ada baris invalid pada eksekusi bersih; "
                "uji gate karantina dengan --inject-probes."
            )

    with st.expander("Detail JSON Audit Cleaning & Benchmark", expanded=False):
        j1, j2 = st.columns(2)
        j1.json(impact)
        j2.json(bench)


def _render_health_tab(metrics, lineage):
    st.header("Observabilitas Pipeline, SLA, Histori Run & Lineage")
    status_val = _resolve_pipeline_status(metrics)
    st.markdown(
        f"Status Eksekusi Terakhir: {_render_status_badge(status_val)} "
        f"&nbsp; | &nbsp; **Run ID:** `{metrics.get('run_id', '-')}`",
        unsafe_allow_html=True,
    )

    s1, s2, s3, s4 = st.columns(4)
    dur = metrics.get("execution_duration_seconds", 0)
    sla = metrics.get("duration_threshold_seconds", 300.0)
    hist = _resolve_historical_health(metrics)
    s1.metric("Durasi Terakhir", f"{dur} dtk (SLA < {sla:.0f} dtk)")
    s2.metric("Baris Warehouse", f"{metrics.get('warehouse_rows', 0):,}")
    s3.metric("Total Run Tercatat", f"{hist.get('total_runs', 0)}")
    s4.metric("Failure Rate Histori", f"{hist.get('failure_rate_pct', 0)}%")

    flow_items = lineage.get("pipeline_flow") or PIPELINE_FLOW
    if flow_items:
        st.markdown("**Alur Data Lineage End-to-End**")
        flow_rows = [
            {"Urutan": idx + 1, "Tahap & Artefak": item}
            for idx, item in enumerate(flow_items)
        ]
        st.dataframe(pd.DataFrame(flow_rows), width="stretch", hide_index=True)

    col_hist, col_alert = st.columns(2)
    with col_hist:
        st.markdown("**Riwayat Eksekusi (`run_history.csv`)**")
        if RUN_HISTORY_CSV.exists():
            run_df = pd.read_csv(RUN_HISTORY_CSV).sort_values(
                "timestamp_utc", ascending=False
            )
            st.dataframe(run_df, width="stretch", hide_index=True)
        else:
            st.info("Belum ada riwayat eksekusi di `run_history.csv`.")

    with col_alert:
        st.markdown("**Log Alerting (`alert_history.jsonl`)**")
        if ALERT_LOG_JSONL.exists():
            raw_lines = ALERT_LOG_JSONL.read_text(encoding="utf-8").splitlines()
            alerts = [json.loads(line) for line in raw_lines if line.strip()]
            if alerts:
                alert_rows = [
                    {
                        "Waktu (UTC)": a.get("timestamp_utc", ""),
                        "Severity": a.get("severity", ""),
                        "Pesan": a.get("message", "").replace("\n", " | "),
                        "Slack": (
                            "Terkirim"
                            if a.get("delivery", {}).get("slack")
                            else "Lokal"
                        ),
                        "Discord": (
                            "Terkirim"
                            if a.get("delivery", {}).get("discord")
                            else "Lokal"
                        ),
                    }
                    for a in reversed(alerts)
                ]
                st.dataframe(pd.DataFrame(alert_rows), width="stretch", hide_index=True)
            else:
                st.info("Belum ada insiden alert yang tercatat.")

    with st.expander("Detail JSON Lineage Manifest", expanded=False):
        st.json(lineage)


def main():
    _inject_operational_styles()
    st.title("Pemantauan Kualitas Udara & Data Processing Workflow")

    if not DUCKDB_PATH.exists():
        st.error(
            "Database warehouse belum tersedia. "
            "Jalankan python -m src.pipeline_runner."
        )
        st.stop()

    metrics = _read_json(LATEST_METRICS_JSON)
    ml_eval = _read_json(ML_RESULTS_JSON)
    q_summary = _read_json(QUARANTINE_SUMMARY_JSON)
    impact = _read_json(CLEANING_IMPACT_JSON)
    bench = _read_json(BENCHMARK_JSON)
    lineage = _read_json(LINEAGE_FILE)
    df_fact = _load_warehouse_fact()

    ingest_info = metrics.get("ingest_summary", {})
    period_start = ingest_info.get("start_date", "2026-09-01")
    period_end = ingest_info.get("end_date", "2026-11-30")
    badge_html = _render_status_badge(_resolve_pipeline_status(metrics))
    st.markdown(
        f"""
        <div class="context-strip">
            <span>
                <strong>Sumber:</strong> Open-Meteo (CAMS &amp; ERA5, CC BY 4.0)
            </span>
            <span><strong>Periode:</strong> {period_start} s.d. {period_end}</span>
            <span><strong>Kota:</strong> 5 Kota Indonesia</span>
            <span><strong>Status Pipeline:</strong> {badge_html}</span>
        </div>
        """,
        unsafe_allow_html=True,
    )

    tab1, tab2, tab3, tab4 = st.tabs(
        [
            "1. EDA & Kota",
            "2. Prediksi & Anomali",
            "3. Kontrak & Benchmark",
            "4. Health & Lineage",
        ]
    )

    with tab1:
        _render_eda_tab(df_fact)
    with tab2:
        _render_ml_tab(df_fact, ml_eval)
    with tab3:
        _render_quality_tab(q_summary, impact, bench)
    with tab4:
        _render_health_tab(metrics, lineage)


if __name__ == "__main__":
    main()
