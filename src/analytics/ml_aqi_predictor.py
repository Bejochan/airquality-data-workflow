"""Model prediksi PM2.5 jam berikutnya dan deteksi anomali multivariat."""

import json
from datetime import datetime, timezone

import duckdb
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest, RandomForestRegressor
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
from sklearn.preprocessing import StandardScaler

from src.common.config import (
    DUCKDB_PATH,
    ML_RESULTS_JSON,
    PROCESSED_DIR,
    ensure_directories,
)

FEATURE_COLS = [
    "pm2_5",
    "pm10",
    "pm2_5_lag_1h",
    "pm2_5_rolling_6h",
    "carbon_monoxide",
    "nitrogen_dioxide",
    "ozone",
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "hour_of_day",
]

ANOMALY_COLS = [
    "pm2_5",
    "pm10",
    "carbon_monoxide",
    "wind_speed_10m",
    "precipitation",
]


def run_ml_analytics(db_path=DUCKDB_PATH, write_outputs=True):
    """Melatih model prediksi PM2.5 (t+1 jam) & anomali, lalu simpan ke DuckDB."""
    ensure_directories()
    con = duckdb.connect(str(db_path))
    try:
        df = con.execute(
            """
            SELECT f.fact_id, f.city_id, c.city_name, f.observation_time,
                   f.hour_of_day, f.pm2_5, f.pm10, f.pm2_5_lag_1h,
                   f.pm2_5_rolling_6h, f.carbon_monoxide, f.nitrogen_dioxide,
                   f.ozone, f.us_aqi, f.temperature_2m, f.relative_humidity_2m,
                   f.precipitation, f.wind_speed_10m
            FROM fact_air_quality_hourly f
            JOIN dim_city c ON f.city_id = c.city_id
            ORDER BY f.city_id, f.observation_time
            """
        ).fetchdf()

        if len(df) < 50:
            raise ValueError("Observasi tidak cukup untuk pemodelan ML (< 50 baris)")

        # Target prediksi t+1 jam per kota tanpa kebocoran target masa depan
        df["target_pm2_5_next_1h"] = df.groupby("city_id")["pm2_5"].shift(-1)
        model_df = df.dropna(subset=["target_pm2_5_next_1h"]).copy()
        model_df = model_df.sort_values("observation_time").reset_index(drop=True)

        unique_times = sorted(model_df["observation_time"].unique())
        split_idx = int(len(unique_times) * 0.8)
        cutoff_time = unique_times[split_idx]

        train_mask = model_df["observation_time"] < cutoff_time
        test_mask = model_df["observation_time"] >= cutoff_time

        X_train = model_df.loc[train_mask, FEATURE_COLS]
        y_train = model_df.loc[train_mask, "target_pm2_5_next_1h"]
        X_test = model_df.loc[test_mask, FEATURE_COLS]
        y_test = model_df.loc[test_mask, "target_pm2_5_next_1h"]

        # Persistence baseline: prediksi t+1 = nilai t sekarang
        baseline_pred = model_df.loc[test_mask, "pm2_5"]
        baseline_mae = mean_absolute_error(y_test, baseline_pred)
        baseline_rmse = float(np.sqrt(mean_squared_error(y_test, baseline_pred)))

        rf = RandomForestRegressor(
            n_estimators=120,
            max_depth=12,
            min_samples_leaf=3,
            random_state=42,
            n_jobs=-1,
        )
        rf.fit(X_train, y_train)
        y_pred_test = rf.predict(X_test)

        rf_mae = mean_absolute_error(y_test, y_pred_test)
        rf_rmse = float(np.sqrt(mean_squared_error(y_test, y_pred_test)))
        rf_r2 = r2_score(y_test, y_pred_test)

        df["predicted_pm2_5"] = rf.predict(df[FEATURE_COLS])

        # Deteksi anomali multivariat menggunakan Isolation Forest
        scaler = StandardScaler()
        anom_features = scaler.fit_transform(df[ANOMALY_COLS].fillna(0.0))
        iso = IsolationForest(contamination=0.025, random_state=42)
        anom_labels = iso.fit_predict(anom_features)
        anom_scores = iso.decision_function(anom_features)

        df["anomaly_score"] = np.round(anom_scores, 5)
        df["is_anomaly"] = anom_labels == -1

        # Update hasil prediksi & anomali kembali ke tabel fakta DuckDB
        updates_df = df[["fact_id", "predicted_pm2_5", "anomaly_score", "is_anomaly"]]
        con.register("v_ml_updates", updates_df)
        con.execute(
            """
            UPDATE fact_air_quality_hourly AS f
            SET predicted_pm2_5 = u.predicted_pm2_5,
                anomaly_score = u.anomaly_score,
                is_anomaly = u.is_anomaly
            FROM v_ml_updates AS u
            WHERE f.fact_id = u.fact_id
            """
        )

        # Ekspor test series preview untuk plotting / notebook / dashboard
        if write_outputs:
            obs_str = model_df.loc[test_mask, "observation_time"].astype(str)
            test_preview = pd.DataFrame(
                {
                    "observation_time": obs_str,
                    "city_name": model_df.loc[test_mask, "city_name"],
                    "actual_next_1h": y_test.values,
                    "predicted_next_1h": np.round(y_pred_test, 3),
                    "baseline_next_1h": baseline_pred.values,
                }
            )
            preview_out = PROCESSED_DIR / "ml_test_predictions.parquet"
            preview_out.parent.mkdir(parents=True, exist_ok=True)
            test_preview.to_parquet(preview_out, index=False)

        feat_imp = sorted(
            zip(FEATURE_COLS, [round(float(x), 4) for x in rf.feature_importances_]),
            key=lambda item: item[1],
            reverse=True,
        )
        anom_cols_preview = [
            "city_name",
            "observation_time",
            "pm2_5",
            "pm10",
            "us_aqi",
            "wind_speed_10m",
            "anomaly_score",
        ]
        top_anomalies = (
            df[df["is_anomaly"]]
            .sort_values("pm2_5", ascending=False)
            .head(10)[anom_cols_preview]
            .copy()
        )
        top_anomalies["observation_time"] = top_anomalies["observation_time"].astype(
            str
        )

        summary = {
            "evaluated_at_utc": datetime.now(timezone.utc).isoformat(),
            "train_rows": int(len(X_train)),
            "test_rows": int(len(X_test)),
            "cutoff_time": str(cutoff_time),
            "baseline_persistence": {
                "mae": round(float(baseline_mae), 3),
                "rmse": round(float(baseline_rmse), 3),
            },
            "random_forest_regressor": {
                "mae": round(float(rf_mae), 3),
                "rmse": round(float(rf_rmse), 3),
                "r2": round(float(rf_r2), 4),
            },
            "feature_importances": [
                {"feature": f, "importance": imp} for f, imp in feat_imp
            ],
            "anomaly_detection": {
                "algorithm": "IsolationForest(contamination=0.025)",
                "total_rows_scored": int(len(df)),
                "anomalies_detected": int(df["is_anomaly"].sum()),
                "anomaly_pct": round(float(df["is_anomaly"].mean() * 100), 2),
                "top_anomalies": top_anomalies.to_dict(orient="records"),
            },
        }
        if write_outputs:
            ML_RESULTS_JSON.write_text(
                json.dumps(summary, indent=2), encoding="utf-8"
            )
        return summary
    finally:
        con.close()
