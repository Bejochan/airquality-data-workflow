"""Unit tests untuk transformasi Polars, feature engineering, dan kategorisasi AQI."""

import pandas as pd

from src.transformation.transform_weather_aq import (
    categorize_aqi_id,
    transform_airquality_data,
)


def test_categorize_aqi_id_boundaries():
    assert categorize_aqi_id(25) == 1
    assert categorize_aqi_id(75) == 2
    assert categorize_aqi_id(120) == 3
    assert categorize_aqi_id(175) == 4
    assert categorize_aqi_id(250) == 5
    assert categorize_aqi_id(350) == 6


def test_transform_airquality_data_computes_lag_and_rolling():
    sample_df = pd.DataFrame(
        [
            {
                "city_id": "SBY",
                "observation_time": f"2026-11-01T0{i}:00",
                "pm10": 40.0 + i,
                "pm2_5": 20.0 + i * 2.0,
                "carbon_monoxide": None if i == 1 else 250.0,
                "nitrogen_dioxide": 18.0,
                "sulphur_dioxide": 6.0,
                "ozone": 45.0,
                "european_aqi": 35.0,
                "us_aqi": 70.0 + i * 15,
                "temperature_2m": 29.0,
                "relative_humidity_2m": 72.0,
                "precipitation": 0.0,
                "wind_speed_10m": 5.5,
            }
            for i in range(4)
        ]
    )

    out_df, impact = transform_airquality_data(
        sample_df,
        raw_joined_count=4,
        quarantine_count=0,
        write_outputs=False,
    )
    assert len(out_df) == 4
    assert out_df["carbon_monoxide"].isna().sum() == 0
    assert "pm2_5_lag_1h" in out_df.columns
    assert "pm2_5_rolling_6h" in out_df.columns
    assert out_df.iloc[1]["pm2_5_lag_1h"] == 20.0
    assert impact["missing_cells_after"] == 0
