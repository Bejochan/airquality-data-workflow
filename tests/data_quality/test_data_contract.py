"""Data quality & contract tests menggunakan Pydantic dan mekanisme karantina."""

import pandas as pd
import pytest
from pydantic import ValidationError

from src.validation.data_contract import MergedAirQualityContract
from src.validation.quarantine import validate_and_quarantine


def test_data_contract_rejects_negative_pm25():
    with pytest.raises(ValidationError):
        MergedAirQualityContract(
            city_id="JKT",
            observation_time="2026-10-01T00:00",
            pm10=35.0,
            pm2_5=-5.0,
            us_aqi=60.0,
            temperature_2m=29.0,
            relative_humidity_2m=75.0,
            precipitation=0.0,
            wind_speed_10m=4.5,
        )


def test_data_contract_rejects_unknown_city():
    with pytest.raises(ValidationError):
        MergedAirQualityContract(
            city_id="MARS",
            observation_time="2026-10-01T00:00",
            pm10=35.0,
            pm2_5=15.0,
            us_aqi=60.0,
            temperature_2m=29.0,
            relative_humidity_2m=75.0,
            precipitation=0.0,
            wind_speed_10m=4.5,
        )


def test_quarantine_isolates_invalid_and_duplicate_rows():
    aq = pd.DataFrame(
        [
            {
                "city_id": "JKT",
                "observation_time": "2026-10-01T00:00",
                "pm10": 42.0,
                "pm2_5": 24.0,
                "us_aqi": 76.0,
            },
            {
                "city_id": "JKT",
                "observation_time": "2026-10-01T00:00",
                "pm10": 42.0,
                "pm2_5": 24.0,
                "us_aqi": 76.0,
            },
            {
                "city_id": "SBY",
                "observation_time": "2026-10-01T01:00",
                "pm10": -10.0,
                "pm2_5": 22.0,
                "us_aqi": 72.0,
            },
        ]
    )
    wx = pd.DataFrame(
        [
            {
                "city_id": "JKT",
                "observation_time": "2026-10-01T00:00",
                "temperature_2m": 29.0,
                "relative_humidity_2m": 78.0,
                "precipitation": 0.0,
                "wind_speed_10m": 5.0,
            },
            {
                "city_id": "SBY",
                "observation_time": "2026-10-01T01:00",
                "temperature_2m": 30.0,
                "relative_humidity_2m": 75.0,
                "precipitation": 0.0,
                "wind_speed_10m": 6.0,
            },
        ]
    )

    valid_df, q_df, summary = validate_and_quarantine(
        aq_df=aq,
        weather_df=wx,
        inject_probe_anomalies=False,
        write_outputs=False,
    )
    assert len(valid_df) == 1
    assert len(q_df) == 2
    assert summary["valid_records"] == 1
    assert summary["quarantined_records"] == 2
