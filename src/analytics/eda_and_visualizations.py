"""Modul EDA dan pembuatan grafik visualisasi analitik dari DuckDB Star Schema."""

import json

import duckdb
import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns

from src.common.config import (
    DUCKDB_PATH,
    FIGURES_DIR,
    ML_RESULTS_JSON,
    PROCESSED_DIR,
    ensure_directories,
)

plt.switch_backend("Agg")
sns.set_theme(style="whitegrid", context="notebook")


def generate_analytics_visualizations(db_path=DUCKDB_PATH):
    """Membuat 4 grafik EDA & evaluasi ML beresolusi tinggi ke reports/figures/."""
    ensure_directories()
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        df = con.execute(
            """
            SELECT f.city_id, c.city_name, d.full_date, d.is_weekend,
                   a.category_name, f.observation_time, f.hour_of_day,
                   f.pm2_5, f.pm10, f.us_aqi, f.temperature_2m,
                   f.relative_humidity_2m, f.precipitation, f.wind_speed_10m,
                   f.is_anomaly, f.anomaly_score
            FROM fact_air_quality_hourly f
            JOIN dim_city c ON f.city_id = c.city_id
            JOIN dim_date d ON f.date_id = d.date_id
            JOIN dim_aqi_category a ON f.aqi_category_id = a.aqi_category_id
            """
        ).fetchdf()
    finally:
        con.close()

    # Figure 1: Distribusi PM2.5 per Kota & Persentase Jam Tidak Sehat (US AQI > 100)
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.8))
    order_cities = (
        df.groupby("city_name")["pm2_5"]
        .mean()
        .sort_values(ascending=False)
        .index.tolist()
    )
    sns.boxplot(
        data=df,
        x="city_name",
        y="pm2_5",
        order=order_cities,
        color="#4C72B0",
        showfliers=False,
        ax=axes[0],
    )
    axes[0].set_title("Distribusi Konsentrasi PM2.5 per Kota (90 Hari)")
    axes[0].set_xlabel("Kota")
    axes[0].set_ylabel("PM2.5 (ug/m3)")

    city_unhealthy = (
        df.assign(is_unhealthy=df["us_aqi"] > 100)
        .groupby("city_name", as_index=False)["is_unhealthy"]
        .mean()
    )
    city_unhealthy["unhealthy_pct"] = city_unhealthy["is_unhealthy"] * 100.0
    sns.barplot(
        data=city_unhealthy.sort_values("unhealthy_pct", ascending=False),
        x="city_name",
        y="unhealthy_pct",
        color="#DD8452",
        ax=axes[1],
    )
    axes[1].set_title("Persentase Jam Kualitas Udara Tidak Sehat (US AQI > 100)")
    axes[1].set_xlabel("Kota")
    axes[1].set_ylabel("Persentase Jam (%)")
    plt.tight_layout()
    fig1_path = FIGURES_DIR / "fig1_city_pm25_distribution.png"
    fig.savefig(fig1_path, dpi=180)
    plt.close(fig)

    # Figure 2: Pola Diurnal 24 Jam & Pengaruh Kondisi Hujan vs Kering
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.8))
    diurnal = df.groupby(["city_name", "hour_of_day"], as_index=False)["pm2_5"].mean()
    sns.lineplot(
        data=diurnal,
        x="hour_of_day",
        y="pm2_5",
        hue="city_name",
        linewidth=2.0,
        ax=axes[0],
    )
    axes[0].set_title("Pola Diurnal Rata-rata PM2.5 (00:00 - 23:00 WIB)")
    axes[0].set_xlabel("Jam (WIB)")
    axes[0].set_ylabel("Rata-rata PM2.5 (ug/m3)")
    axes[0].set_xticks(range(0, 24, 3))
    axes[0].legend(title="Kota", fontsize=8)

    rain_df = df.assign(
        rain_status=df["precipitation"].apply(
            lambda x: "Hujan (>0.1mm)" if x > 0.1 else "Kering"
        ),
        day_type=df["is_weekend"].apply(lambda w: "Akhir Pekan" if w else "Hari Kerja"),
    )
    sns.barplot(
        data=rain_df,
        x="day_type",
        y="pm2_5",
        hue="rain_status",
        errorbar=None,
        ax=axes[1],
    )
    axes[1].set_title("Dampak Curah Hujan & Tipe Hari terhadap PM2.5")
    axes[1].set_xlabel("Tipe Hari")
    axes[1].set_ylabel("Rata-rata PM2.5 (ug/m3)")
    max_rain_bar = float(
        rain_df.groupby(["day_type", "rain_status"])["pm2_5"].mean().max()
    )
    axes[1].set_ylim(0, max_rain_bar * 1.32)
    axes[1].legend(title="Kondisi Cuaca", loc="upper right")
    plt.tight_layout()
    fig2_path = FIGURES_DIR / "fig2_diurnal_and_weather_impact.png"
    fig.savefig(fig2_path, dpi=180)
    plt.close(fig)

    # Figure 3: Evaluasi Model Prediksi PM2.5 (t+1 Jam) & Feature Importance
    pred_path = PROCESSED_DIR / "ml_test_predictions.parquet"
    ml_meta = json.loads(ML_RESULTS_JSON.read_text(encoding="utf-8"))
    pred_df = pd.read_parquet(pred_path)
    jkt_test = pred_df[pred_df["city_name"] == "Jakarta"].head(120).copy()

    fig, axes = plt.subplots(1, 2, figsize=(12, 4.8))
    axes[0].plot(
        range(len(jkt_test)),
        jkt_test["actual_next_1h"],
        label="Aktual (t+1h)",
        color="#1F77B4",
        linewidth=1.8,
    )
    axes[0].plot(
        range(len(jkt_test)),
        jkt_test["predicted_next_1h"],
        label=f"Prediksi RF (R2={ml_meta['random_forest_regressor']['r2']})",
        color="#D62728",
        linestyle="--",
        linewidth=1.6,
    )
    axes[0].set_title("Aktual vs Prediksi PM2.5 (120 Jam Pertama Test Set - Jakarta)")
    axes[0].set_xlabel("Indeks Jam Uji")
    axes[0].set_ylabel("PM2.5 t+1h (ug/m3)")
    axes[0].legend()

    imp_df = pd.DataFrame(ml_meta["feature_importances"]).head(8)
    sns.barplot(
        data=imp_df,
        x="importance",
        y="feature",
        color="#55A868",
        ax=axes[1],
    )
    axes[1].set_title("Top 8 Fitur Prediktor Random Forest")
    axes[1].set_xlabel("Tingkat Kepentingan Fitur")
    axes[1].set_ylabel("")
    plt.tight_layout(w_pad=2.5)
    fig3_path = FIGURES_DIR / "fig3_ml_forecast_and_importance.png"
    fig.savefig(fig3_path, dpi=180)
    plt.close(fig)

    # Figure 4: Deteksi Anomali Multivariat (Kecepatan Angin vs PM2.5)
    fig, ax = plt.subplots(figsize=(9, 4.8))
    normal_df = df[~df["is_anomaly"]]
    anom_df = df[df["is_anomaly"]]
    ax.scatter(
        normal_df["wind_speed_10m"],
        normal_df["pm2_5"],
        alpha=0.35,
        s=14,
        color="#4C72B0",
        label=f"Normal ({len(normal_df)} jam)",
    )
    ax.scatter(
        anom_df["wind_speed_10m"],
        anom_df["pm2_5"],
        alpha=0.85,
        s=28,
        color="#D62728",
        marker="^",
        label=f"Anomali IsolationForest ({len(anom_df)} jam)",
    )
    ax.set_title("Deteksi Anomali Kualitas Udara: Kecepatan Angin vs PM2.5")
    ax.set_xlabel("Kecepatan Angin 10m (km/h)")
    ax.set_ylabel("Konsentrasi PM2.5 (ug/m3)")
    ax.legend()
    plt.tight_layout()
    fig4_path = FIGURES_DIR / "fig4_anomaly_detection_scatter.png"
    fig.savefig(fig4_path, dpi=180)
    plt.close(fig)

    return [str(fig1_path), str(fig2_path), str(fig3_path), str(fig4_path)]
