"""Modul ingestion Open-Meteo API dengan chunk pagination, backoff, dan watermark."""

import json
import logging
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests

from src.common.config import (
    AQ_API_URL,
    AQ_HOURLY_VARS,
    AQ_RAW_PARQUET,
    CHUNK_DAYS,
    CITIES,
    DEFAULT_END_DATE,
    DEFAULT_START_DATE,
    SAMPLE_DIR,
    WATERMARK_FILE,
    WEATHER_API_URL,
    WEATHER_HOURLY_VARS,
    WEATHER_RAW_PARQUET,
    ensure_directories,
)

logger = logging.getLogger(__name__)


def build_date_chunks(start_str, end_str, chunk_days=CHUNK_DAYS):
    """Memecah rentang tanggal menjadi halaman window kecil agar request stabil."""
    start_dt = date.fromisoformat(start_str)
    end_dt = date.fromisoformat(end_str)
    if end_dt < start_dt:
        raise ValueError("end_date tidak boleh lebih kecil dari start_date")

    chunks = []
    cursor = start_dt
    while cursor <= end_dt:
        window_end = min(cursor + timedelta(days=chunk_days - 1), end_dt)
        chunks.append((cursor.isoformat(), window_end.isoformat()))
        cursor = window_end + timedelta(days=1)
    return chunks


def fetch_with_retry(
    session, url, params, max_retries=4, timeout=20, backoff_base=1.0
):
    """Melakukan HTTP GET dengan penanganan rate-limit (429), timeout, dan backoff."""
    last_error = None
    for attempt in range(max_retries):
        try:
            response = session.get(url, params=params, timeout=timeout)
            if response.status_code == 429:
                default_wait = backoff_base * (2**attempt)
                retry_after = float(
                    response.headers.get("Retry-After", default_wait)
                )
                logger.warning("Rate limited (429); sleep %.2fs.", retry_after)
                time.sleep(retry_after)
                continue
            if 500 <= response.status_code < 600:
                raise requests.HTTPError(
                    f"Server error HTTP {response.status_code}", response=response
                )
            response.raise_for_status()
            return response.json()
        except (requests.Timeout, requests.ConnectionError, requests.HTTPError) as exc:
            last_error = exc
            if attempt < max_retries - 1:
                delay = backoff_base * (2**attempt)
                logger.warning(
                    "Request attempt %s/%s failed (%s); retrying in %.2fs.",
                    attempt + 1,
                    max_retries,
                    exc,
                    delay,
                )
                time.sleep(delay)
    raise RuntimeError(
        f"Failed fetching {url} after {max_retries} attempts: {last_error}"
    )


def load_watermark(path=WATERMARK_FILE):
    """Memuat state watermark incremental ingestion dari berkas JSON."""
    if not Path(path).exists():
        return {"cities": {}, "updated_at_utc": None}
    return json.loads(Path(path).read_text(encoding="utf-8"))


def save_watermark(state, path=WATERMARK_FILE):
    """Menyimpan checkpoint watermark terbaru secara aman."""
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    state["updated_at_utc"] = datetime.now(timezone.utc).isoformat()
    Path(path).write_text(json.dumps(state, indent=2), encoding="utf-8")


def _hourly_payload_to_frame(payload, city, metric_keys, ingested_at):
    hourly = payload.get("hourly") or {}
    times = hourly.get("time") or []
    if not times:
        return pd.DataFrame()
    data = {
        "city_id": [city.city_id] * len(times),
        "city_name": [city.city_name] * len(times),
        "observation_time": times,
        "ingested_at_utc": [ingested_at] * len(times),
    }
    for key in metric_keys:
        data[key] = hourly.get(key, [None] * len(times))
    return pd.DataFrame(data)


def _upsert_parquet(new_df, parquet_path, key_cols):
    if new_df.empty:
        if parquet_path.exists():
            return pd.read_parquet(parquet_path)
        return new_df
    if parquet_path.exists():
        existing = pd.read_parquet(parquet_path)
        combined = pd.concat([existing, new_df], ignore_index=True)
    else:
        combined = new_df
    combined = combined.drop_duplicates(subset=key_cols, keep="last")
    combined = combined.sort_values(key_cols)
    combined.to_parquet(parquet_path, index=False)
    return combined


def ingest_openmeteo_data(
    start_date=None,
    end_date=None,
    use_watermark=True,
    sample_mode=False,
    rate_limit_sleep=0.15,
):
    """Menarik data Air Quality & Weather secara inkremental dan menyimpan Parquet."""
    ensure_directories()
    if sample_mode:
        aq_sample = SAMPLE_DIR / "aq_sample.csv"
        wx_sample = SAMPLE_DIR / "weather_sample.csv"
        if not aq_sample.exists() or not wx_sample.exists():
            raise FileNotFoundError("Sample CSV tidak ditemukan di data/sample/")
        aq_df = pd.read_csv(aq_sample)
        wx_df = pd.read_csv(wx_sample)
        aq_df.to_parquet(AQ_RAW_PARQUET, index=False)
        wx_df.to_parquet(WEATHER_RAW_PARQUET, index=False)
        return {
            "mode": "sample",
            "aq_rows_added": len(aq_df),
            "weather_rows_added": len(wx_df),
            "total_aq_rows": len(aq_df),
            "total_weather_rows": len(wx_df),
            "windows_fetched": 0,
            "windows_skipped_watermark": 0,
        }

    start_str = start_date or DEFAULT_START_DATE
    end_str = end_date or DEFAULT_END_DATE
    chunks = build_date_chunks(start_str, end_str, CHUNK_DAYS)
    watermark = load_watermark()
    city_marks = watermark.setdefault("cities", {})

    aq_frames = []
    wx_frames = []
    windows_fetched = 0
    windows_skipped = 0
    ingested_at = datetime.now(timezone.utc).isoformat()

    session = requests.Session()
    try:
        for city in CITIES:
            last_end_date = city_marks.get(city.city_id, {}).get("last_date")
            for w_start, w_end in chunks:
                if use_watermark and last_end_date and w_end <= last_end_date:
                    windows_skipped += 1
                    continue

                aq_params = {
                    "latitude": city.latitude,
                    "longitude": city.longitude,
                    "hourly": ",".join(AQ_HOURLY_VARS),
                    "start_date": w_start,
                    "end_date": w_end,
                    "timezone": "Asia/Jakarta",
                }
                wx_params = {
                    "latitude": city.latitude,
                    "longitude": city.longitude,
                    "hourly": ",".join(WEATHER_HOURLY_VARS),
                    "start_date": w_start,
                    "end_date": w_end,
                    "timezone": "Asia/Jakarta",
                }

                aq_json = fetch_with_retry(session, AQ_API_URL, aq_params)
                time.sleep(rate_limit_sleep)
                wx_json = fetch_with_retry(session, WEATHER_API_URL, wx_params)
                time.sleep(rate_limit_sleep)

                aq_chunk_df = _hourly_payload_to_frame(
                    aq_json, city, AQ_HOURLY_VARS, ingested_at
                )
                wx_chunk_df = _hourly_payload_to_frame(
                    wx_json, city, WEATHER_HOURLY_VARS, ingested_at
                )
                if not aq_chunk_df.empty:
                    aq_frames.append(aq_chunk_df)
                if not wx_chunk_df.empty:
                    wx_frames.append(wx_chunk_df)
                windows_fetched += 1

            max_city_date = max([end_str, last_end_date or ""])
            city_marks[city.city_id] = {
                "last_date": max_city_date,
                "last_sync_utc": ingested_at,
            }
    finally:
        session.close()

    new_aq = pd.concat(aq_frames, ignore_index=True) if aq_frames else pd.DataFrame()
    new_wx = pd.concat(wx_frames, ignore_index=True) if wx_frames else pd.DataFrame()

    total_aq = _upsert_parquet(new_aq, AQ_RAW_PARQUET, ["city_id", "observation_time"])
    total_wx = _upsert_parquet(
        new_wx, WEATHER_RAW_PARQUET, ["city_id", "observation_time"]
    )
    save_watermark(watermark)

    # Ekspor sampel kecil aman untuk GitHub repo & smoke test
    if not total_aq.empty and not total_wx.empty:
        total_aq.head(120).to_csv(SAMPLE_DIR / "aq_sample.csv", index=False)
        total_wx.head(120).to_csv(SAMPLE_DIR / "weather_sample.csv", index=False)

    return {
        "mode": "api_live",
        "start_date": start_str,
        "end_date": end_str,
        "aq_rows_added": len(new_aq),
        "weather_rows_added": len(new_wx),
        "total_aq_rows": len(total_aq),
        "total_weather_rows": len(total_wx),
        "windows_fetched": windows_fetched,
        "windows_skipped_watermark": windows_skipped,
    }
