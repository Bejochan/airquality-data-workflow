"""Unit test untuk DuckDB Star Schema load + ML predictor & anomaly detector."""

import tempfile
from pathlib import Path

import duckdb
import pandas as pd

from src.analytics.ml_aqi_predictor import run_ml_analytics
from src.modeling.warehouse_loader import load_star_schema
from src.transformation.transform_weather_aq import transform_airquality_data


def test_star_schema_and_ml_end_to_end_on_temp_db():
    rows = []
    for day in range(1, 5):
        for hour in range(24):
            rows.append(
                {
                    "city_id": "JKT",
                    "observation_time": f"2026-10-{day:02d}T{hour:02d}:00",
                    "pm10": 45.0 + (hour % 8) * 3.0,
                    "pm2_5": 22.0 + (hour % 6) * 2.5,
                    "carbon_monoxide": 300.0 + hour * 2.0,
                    "nitrogen_dioxide": 20.0,
                    "sulphur_dioxide": 7.0,
                    "ozone": 40.0,
                    "european_aqi": 45.0,
                    "us_aqi": 80.0 + (hour % 6) * 5.0,
                    "temperature_2m": 28.0 + (hour % 5),
                    "relative_humidity_2m": 75.0,
                    "precipitation": 0.2 if hour % 12 == 0 else 0.0,
                    "wind_speed_10m": 4.0 + (hour % 4),
                }
            )
    valid_df = pd.DataFrame(rows)
    processed_df, _ = transform_airquality_data(valid_df, write_outputs=False)

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_db = Path(tmpdir) / "test_dw.duckdb"
        dw_res = load_star_schema(processed_df, db_path=tmp_db)
        assert dw_res["fact_rows"] == 96
        assert dw_res["assertions_passed"] is True

        # Idempotency check: load twice must preserve exact 96 rows
        dw_res2 = load_star_schema(processed_df, db_path=tmp_db)
        assert dw_res2["fact_rows"] == 96

        ml_res = run_ml_analytics(db_path=tmp_db, write_outputs=False)
        assert ml_res["anomaly_detection"]["total_rows_scored"] == 96
        assert ml_res["random_forest_regressor"]["mae"] >= 0.0

        con = duckdb.connect(str(tmp_db), read_only=True)
        try:
            pred_nulls = con.execute(
                "SELECT COUNT(*) FROM fact_air_quality_hourly "
                "WHERE predicted_pm2_5 IS NULL"
            ).fetchone()[0]
            assert pred_nulls == 0
        finally:
            con.close()
