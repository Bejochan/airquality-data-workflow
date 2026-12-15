"""Konfigurasi global, metadata kota, ambang AQI, dan path direktori."""

import os
from dataclasses import dataclass
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
SAMPLE_DIR = DATA_DIR / "sample"
STATE_DIR = DATA_DIR / "state"
QUARANTINE_DIR = DATA_DIR / "quarantine"
PROCESSED_DIR = DATA_DIR / "processed"
WAREHOUSE_DIR = DATA_DIR / "warehouse"
METRICS_DIR = DATA_DIR / "metrics"
SQL_DIR = PROJECT_ROOT / "sql"
REPORTS_DIR = PROJECT_ROOT / "reports"
FIGURES_DIR = REPORTS_DIR / "figures"

WATERMARK_FILE = STATE_DIR / "watermark.json"
LINEAGE_FILE = STATE_DIR / "lineage_manifest.json"
AQ_RAW_PARQUET = RAW_DIR / "aq_raw.parquet"
WEATHER_RAW_PARQUET = RAW_DIR / "weather_raw.parquet"
QUARANTINE_PARQUET = QUARANTINE_DIR / "quarantined_records.parquet"
QUARANTINE_SUMMARY_JSON = QUARANTINE_DIR / "quarantine_summary.json"
PROCESSED_PARQUET = PROCESSED_DIR / "cleaned_merged_airquality.parquet"
CLEANING_IMPACT_JSON = PROCESSED_DIR / "cleaning_impact_report.json"
DUCKDB_PATH = WAREHOUSE_DIR / "airquality_dw.duckdb"
LATEST_METRICS_JSON = METRICS_DIR / "latest_metrics.json"
RUN_HISTORY_CSV = METRICS_DIR / "run_history.csv"
BENCHMARK_JSON = METRICS_DIR / "benchmark_results.json"
ML_RESULTS_JSON = METRICS_DIR / "ml_evaluation.json"
ALERT_LOG_JSONL = METRICS_DIR / "alert_history.jsonl"

AQ_API_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"
WEATHER_API_URL = "https://archive-api.open-meteo.com/v1/archive"

AQ_HOURLY_VARS = [
    "pm10",
    "pm2_5",
    "carbon_monoxide",
    "nitrogen_dioxide",
    "sulphur_dioxide",
    "ozone",
    "european_aqi",
    "us_aqi",
]

WEATHER_HOURLY_VARS = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
]

DEFAULT_START_DATE = os.getenv("OPENMETEO_START_DATE", "2026-09-01")
DEFAULT_END_DATE = os.getenv("OPENMETEO_END_DATE", "2026-11-30")
CHUNK_DAYS = 14

DURATION_THRESHOLD_SECONDS = 300.0
QUARANTINE_THRESHOLD_PCT = 5.0


@dataclass(frozen=True)
class CitySpec:
    city_id: str
    city_name: str
    province: str
    latitude: float
    longitude: float
    elevation_m: float


CITIES = [
    CitySpec("JKT", "Jakarta", "DKI Jakarta", -6.2088, 106.8456, 8.0),
    CitySpec("SBY", "Surabaya", "Jawa Timur", -7.2575, 112.7521, 8.0),
    CitySpec("BDG", "Bandung", "Jawa Barat", -6.9175, 107.6191, 768.0),
    CitySpec("SMG", "Semarang", "Jawa Tengah", -6.9667, 110.4167, 4.0),
    CitySpec("MDN", "Medan", "Sumatera Utara", 3.5952, 98.6722, 25.0),
]

CITY_MAP = {c.city_id: c for c in CITIES}

AQI_CATEGORIES = [
    (1, "Good", 0, 50, "Kualitas udara baik; aman beraktivitas luar ruangan."),
    (2, "Moderate", 51, 100, "Kualitas udara sedang; kelompok sensitif waspada."),
    (
        3,
        "Unhealthy for Sensitive Groups",
        101,
        150,
        "Kurangi aktivitas berat luar ruangan bagi kelompok sensitif.",
    ),
    (4, "Unhealthy", 151, 200, "Dampak kesehatan mulai terasa pada populasi umum."),
    (
        5,
        "Very Unhealthy",
        201,
        300,
        "Peringatan kesehatan serius; batasi aktivitas luar ruang.",
    ),
    (6, "Hazardous", 301, 1000, "Kondisi berbahaya; hindari paparan udara luar."),
]


def ensure_directories():
    """Memastikan seluruh direktori runtime data dan laporan tersedia."""
    for folder in (
        DATA_DIR,
        RAW_DIR,
        SAMPLE_DIR,
        STATE_DIR,
        QUARANTINE_DIR,
        PROCESSED_DIR,
        WAREHOUSE_DIR,
        METRICS_DIR,
        FIGURES_DIR,
    ):
        folder.mkdir(parents=True, exist_ok=True)


def load_local_env(env_path=None):
    """Memuat pasangan KEY=VALUE dari .env lokal bila belum terpasang di env."""
    target = Path(env_path or (PROJECT_ROOT / ".env"))
    if not target.exists():
        return
    for raw_line in target.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        if key and val and not os.environ.get(key):
            os.environ[key] = val
