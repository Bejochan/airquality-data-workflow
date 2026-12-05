"""Transformasi Polars, feature engineering, analisis dampak cleaning, benchmark."""

import json
import time
from datetime import datetime, timezone

import pandas as pd
import polars as pl

from src.common.config import (
    BENCHMARK_JSON,
    CLEANING_IMPACT_JSON,
    PROCESSED_PARQUET,
    ensure_directories,
)


def categorize_aqi_id(us_aqi):
    """Memetakan skor US AQI numerik ke ID kategori dimensi (1..6)."""
    if us_aqi <= 50:
        return 1
    if us_aqi <= 100:
        return 2
    if us_aqi <= 150:
        return 3
    if us_aqi <= 200:
        return 4
    if us_aqi <= 300:
        return 5
    return 6


def transform_airquality_data(
    valid_df,
    raw_joined_count=None,
    quarantine_count=0,
    write_outputs=True,
):
    """Membersihkan nilai opsional, fitur lag/rolling, dan catat dampak cleaning."""
    ensure_directories()
    if valid_df.empty:
        raise ValueError("Tidak ada baris valid untuk ditransformasikan")

    before_stats = {
        "input_rows": int(raw_joined_count or len(valid_df)),
        "valid_rows_post_contract": int(len(valid_df)),
        "quarantined_rows": int(quarantine_count),
        "pm2_5_mean_before": round(float(valid_df["pm2_5"].mean()), 3),
        "pm2_5_max_before": round(float(valid_df["pm2_5"].max()), 3),
        "missing_cells_optional_before": int(
            valid_df[
                ["carbon_monoxide", "nitrogen_dioxide", "sulphur_dioxide", "ozone"]
            ]
            .isna()
            .sum()
            .sum()
        ),
    }

    pl_df = pl.from_pandas(valid_df)
    optional_cols = [
        "carbon_monoxide",
        "nitrogen_dioxide",
        "sulphur_dioxide",
        "ozone",
        "european_aqi",
    ]
    for col in optional_cols:
        if col in pl_df.columns:
            pl_df = pl_df.with_columns(
                pl.col(col)
                .cast(pl.Float64)
                .fill_null(pl.col(col).median().over("city_id"))
                .fill_null(0.0)
            )

    pl_df = (
        pl_df.with_columns(
            pl.col("observation_time").str.to_datetime().alias("obs_dt"),
        )
        .sort(["city_id", "obs_dt"])
        .with_columns(
            pl.col("obs_dt").dt.strftime("%Y%m%d").cast(pl.Int32).alias("date_id"),
            pl.col("obs_dt").dt.hour().cast(pl.Int32).alias("hour_of_day"),
            pl.col("obs_dt").dt.weekday().cast(pl.Int32).alias("day_of_week"),
            (pl.col("obs_dt").dt.weekday() >= 6).alias("is_weekend"),
            pl.col("pm2_5")
            .shift(1)
            .over("city_id")
            .fill_null(pl.col("pm2_5"))
            .alias("pm2_5_lag_1h"),
            pl.col("pm2_5")
            .rolling_mean(window_size=6, min_samples=1)
            .over("city_id")
            .alias("pm2_5_rolling_6h"),
            (pl.col("pm2_5") / (pl.col("pm10") + 1e-6))
            .clip(0.0, 1.5)
            .alias("pm_ratio"),
            (
                0.8 * pl.col("temperature_2m")
                + (pl.col("relative_humidity_2m") / 100.0)
                * (pl.col("temperature_2m") - 14.3)
                + 4.6
            ).alias("temp_humidity_index"),
            pl.when(pl.col("us_aqi") <= 50)
            .then(1)
            .when(pl.col("us_aqi") <= 100)
            .then(2)
            .when(pl.col("us_aqi") <= 150)
            .then(3)
            .when(pl.col("us_aqi") <= 200)
            .then(4)
            .when(pl.col("us_aqi") <= 300)
            .then(5)
            .otherwise(6)
            .cast(pl.Int32)
            .alias("aqi_category_id"),
        )
        .drop("obs_dt")
    )

    out_pd = pl_df.to_pandas()
    if write_outputs:
        out_pd.to_parquet(PROCESSED_PARQUET, index=False)

    impact_report = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        **before_stats,
        "output_rows": int(len(out_pd)),
        "pm2_5_mean_after": round(float(out_pd["pm2_5"].mean()), 3),
        "pm2_5_max_after": round(float(out_pd["pm2_5"].max()), 3),
        "us_aqi_mean_after": round(float(out_pd["us_aqi"].mean()), 3),
        "missing_cells_after": int(out_pd.isna().sum().sum()),
        "impact_note": (
            "Karantina mengeluarkan record invalid fisik/domain sehingga mencegah "
            "distorsi rata-rata; imputasi median per-kota menjaga kontinuitas lag."
        ),
    }
    if write_outputs:
        CLEANING_IMPACT_JSON.write_text(
            json.dumps(impact_report, indent=2), encoding="utf-8"
        )
    return out_pd, impact_report


def benchmark_polars_vs_pandas(processed_df, scale_factor=10, repeats=3):
    """Mengukur performa transformasi agregasi Pandas vs Polars (Eager & Lazy)."""
    ensure_directories()
    scaled_pd = pd.concat([processed_df] * scale_factor, ignore_index=True)
    row_count = len(scaled_pd)

    def run_pandas():
        df = scaled_pd.copy()
        df["pm_diff"] = df["pm2_5"] - df["pm2_5_rolling_6h"]
        _ = df.groupby("city_id", as_index=False).agg(
            avg_pm25=("pm2_5", "mean"),
            max_aqi=("us_aqi", "max"),
            avg_diff=("pm_diff", "mean"),
        )

    scaled_pl = pl.from_pandas(scaled_pd)

    def run_polars_eager():
        (
            scaled_pl.with_columns(
                (pl.col("pm2_5") - pl.col("pm2_5_rolling_6h")).alias("pm_diff")
            )
            .group_by("city_id")
            .agg(
                pl.col("pm2_5").mean().alias("avg_pm25"),
                pl.col("us_aqi").max().alias("max_aqi"),
                pl.col("pm_diff").mean().alias("avg_diff"),
            )
        )

    def run_polars_lazy():
        (
            scaled_pl.lazy()
            .with_columns(
                (pl.col("pm2_5") - pl.col("pm2_5_rolling_6h")).alias("pm_diff")
            )
            .group_by("city_id")
            .agg(
                pl.col("pm2_5").mean().alias("avg_pm25"),
                pl.col("us_aqi").max().alias("max_aqi"),
                pl.col("pm_diff").mean().alias("avg_diff"),
            )
            .collect()
        )

    timings = {}
    for label, fn in [
        ("pandas_eager_ms", run_pandas),
        ("polars_eager_ms", run_polars_eager),
        ("polars_lazy_ms", run_polars_lazy),
    ]:
        samples = []
        for _ in range(repeats):
            t0 = time.perf_counter()
            fn()
            samples.append((time.perf_counter() - t0) * 1000.0)
        timings[label] = round(sum(samples) / len(samples), 2)

    speedup = round(
        timings["pandas_eager_ms"] / max(timings["polars_lazy_ms"], 0.01), 2
    )
    result = {
        "benchmark_rows": row_count,
        "repeats": repeats,
        **timings,
        "speedup_polars_lazy_vs_pandas": speedup,
    }
    BENCHMARK_JSON.write_text(json.dumps(result, indent=2), encoding="utf-8")
    return result
