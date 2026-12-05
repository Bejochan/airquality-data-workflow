"""Gate validasi data contract dan mekanisme karantina record cacat."""

import json
from datetime import datetime, timezone

import pandas as pd
from pydantic import ValidationError

from src.common.config import (
    AQ_RAW_PARQUET,
    QUARANTINE_PARQUET,
    QUARANTINE_SUMMARY_JSON,
    WEATHER_RAW_PARQUET,
    ensure_directories,
)
from src.validation.data_contract import MergedAirQualityContract


def _clean_optional(value):
    if pd.isna(value):
        return None
    return value


def validate_and_quarantine(
    aq_df=None,
    weather_df=None,
    inject_probe_anomalies=False,
    write_outputs=True,
):
    """Menggabungkan AQ+Weather, memvalidasi contract, dan mengarantina invalid."""
    ensure_directories()
    if aq_df is None:
        aq_df = pd.read_parquet(AQ_RAW_PARQUET)
    if weather_df is None:
        weather_df = pd.read_parquet(WEATHER_RAW_PARQUET)

    merged = pd.merge(
        aq_df,
        weather_df,
        on=["city_id", "observation_time"],
        how="inner",
        suffixes=("_aq", "_wx"),
    )

    if inject_probe_anomalies:
        # Injeksi 3 record cacat terkendali untuk membuktikan gate karantina aktif.
        bad_probes = pd.DataFrame(
            [
                {
                    "city_id": "JKT",
                    "observation_time": "2026-11-30T23:00-BAD1",
                    "pm10": -45.0,
                    "pm2_5": 18.0,
                    "us_aqi": 70.0,
                    "temperature_2m": 30.0,
                    "relative_humidity_2m": 75.0,
                    "precipitation": 0.0,
                    "wind_speed_10m": 5.0,
                },
                {
                    "city_id": "UNKNOWN",
                    "observation_time": "2026-11-30T23:00",
                    "pm10": 40.0,
                    "pm2_5": 25.0,
                    "us_aqi": 90.0,
                    "temperature_2m": 28.0,
                    "relative_humidity_2m": 80.0,
                    "precipitation": 0.0,
                    "wind_speed_10m": 4.0,
                },
                {
                    "city_id": "SBY",
                    "observation_time": "2026-11-30T22:00",
                    "pm10": 50.0,
                    "pm2_5": 32.0,
                    "us_aqi": 110.0,
                    "temperature_2m": 29.0,
                    "relative_humidity_2m": 155.0,
                    "precipitation": 0.0,
                    "wind_speed_10m": 6.0,
                },
            ]
        )
        merged = pd.concat([merged, bad_probes], ignore_index=True)

    valid_records = []
    quarantined_records = []
    seen_keys = set()
    duplicate_count = 0

    for row in merged.to_dict(orient="records"):
        key = (row.get("city_id"), row.get("observation_time"))
        if key in seen_keys:
            duplicate_count += 1
            row["rejection_reason"] = (
                "Duplicate composite key (city_id, observation_time)"
            )
            row["quarantined_at_utc"] = datetime.now(timezone.utc).isoformat()
            quarantined_records.append(row)
            continue

        payload = {
            "city_id": str(row.get("city_id", "")),
            "observation_time": str(row.get("observation_time", "")),
            "pm10": _clean_optional(row.get("pm10")),
            "pm2_5": _clean_optional(row.get("pm2_5")),
            "carbon_monoxide": _clean_optional(row.get("carbon_monoxide")),
            "nitrogen_dioxide": _clean_optional(row.get("nitrogen_dioxide")),
            "sulphur_dioxide": _clean_optional(row.get("sulphur_dioxide")),
            "ozone": _clean_optional(row.get("ozone")),
            "european_aqi": _clean_optional(row.get("european_aqi")),
            "us_aqi": _clean_optional(row.get("us_aqi")),
            "temperature_2m": _clean_optional(row.get("temperature_2m")),
            "relative_humidity_2m": _clean_optional(row.get("relative_humidity_2m")),
            "precipitation": _clean_optional(row.get("precipitation")),
            "wind_speed_10m": _clean_optional(row.get("wind_speed_10m")),
        }

        try:
            validated = MergedAirQualityContract(**payload)
            seen_keys.add(key)
            valid_records.append(validated.model_dump())
        except ValidationError as exc:
            err_msg = "; ".join(
                f"{'.'.join(str(x) for x in e['loc'])}: {e['msg']}"
                for e in exc.errors()
            )
            bad_row = dict(row)
            bad_row["rejection_reason"] = err_msg[:400]
            bad_row["quarantined_at_utc"] = datetime.now(timezone.utc).isoformat()
            quarantined_records.append(bad_row)

    valid_df = pd.DataFrame(valid_records)
    quarantine_df = pd.DataFrame(quarantined_records)
    if write_outputs:
        quarantine_df.to_parquet(QUARANTINE_PARQUET, index=False)

    total_input = len(merged)
    quarantine_pct = (
        round(len(quarantine_df) / total_input * 100, 3) if total_input else 0.0
    )
    summary = {
        "validated_at_utc": datetime.now(timezone.utc).isoformat(),
        "total_merged_records": total_input,
        "valid_records": len(valid_df),
        "quarantined_records": len(quarantine_df),
        "duplicate_dropped": duplicate_count,
        "quarantine_rate_pct": quarantine_pct,
        "sample_rejection_reasons": (
            quarantine_df["rejection_reason"].value_counts().head(5).to_dict()
            if not quarantine_df.empty
            else {}
        ),
    }
    if write_outputs:
        QUARANTINE_SUMMARY_JSON.write_text(
            json.dumps(summary, indent=2), encoding="utf-8"
        )
    return valid_df, quarantine_df, summary
