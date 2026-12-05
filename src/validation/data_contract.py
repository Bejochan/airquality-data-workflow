"""Definisi kontrak data berbasis Pydantic untuk validasi kualitas input."""

from datetime import datetime
from typing import Optional

from pydantic import BaseModel, Field, field_validator

from src.common.config import CITY_MAP


class MergedAirQualityContract(BaseModel):
    """Kontrak skema ketat observasi kualitas udara dan cuaca per jam."""

    city_id: str = Field(min_length=2, max_length=10)
    observation_time: str
    pm10: float = Field(ge=0.0, le=2000.0)
    pm2_5: float = Field(ge=0.0, le=1000.0)
    carbon_monoxide: Optional[float] = Field(default=None, ge=0.0, le=50000.0)
    nitrogen_dioxide: Optional[float] = Field(default=None, ge=0.0, le=2000.0)
    sulphur_dioxide: Optional[float] = Field(default=None, ge=0.0, le=2000.0)
    ozone: Optional[float] = Field(default=None, ge=0.0, le=1000.0)
    european_aqi: Optional[float] = Field(default=None, ge=0.0, le=1000.0)
    us_aqi: float = Field(ge=0.0, le=1000.0)
    temperature_2m: float = Field(ge=-10.0, le=60.0)
    relative_humidity_2m: float = Field(ge=0.0, le=100.0)
    precipitation: float = Field(ge=0.0, le=500.0)
    wind_speed_10m: float = Field(ge=0.0, le=200.0)

    @field_validator("city_id")
    @classmethod
    def check_known_city(cls, value):
        if value not in CITY_MAP:
            raise ValueError(f"Unknown city_id: {value}")
        return value

    @field_validator("observation_time")
    @classmethod
    def check_iso_timestamp(cls, value):
        datetime.fromisoformat(str(value))
        return str(value)
