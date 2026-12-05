"""Unit tests untuk modul ingestion Open-Meteo (pagination, retry, watermark)."""

import tempfile
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from src.ingestion.openmeteo_ingestor import (
    build_date_chunks,
    fetch_with_retry,
    load_watermark,
    save_watermark,
)


def test_build_date_chunks_splits_91_days_into_7_windows():
    chunks = build_date_chunks("2026-09-01", "2026-11-30", chunk_days=14)
    assert len(chunks) == 7
    assert chunks[0] == ("2026-09-01", "2026-09-14")
    assert chunks[-1] == ("2026-11-24", "2026-11-30")


def test_build_date_chunks_invalid_range_raises():
    with pytest.raises(ValueError):
        build_date_chunks("2026-11-30", "2026-09-01")


@patch("src.ingestion.openmeteo_ingestor.time.sleep", return_value=None)
def test_fetch_with_retry_handles_rate_limit_429_then_succeeds(_mock_sleep):
    resp_429 = MagicMock(status_code=429, headers={"Retry-After": "0"})
    resp_ok = MagicMock(status_code=200)
    resp_ok.json.return_value = {"hourly": {"time": ["2026-09-01T00:00"]}}

    session = MagicMock()
    session.get.side_effect = [resp_429, resp_ok]

    payload = fetch_with_retry(session, "https://example.test", {}, max_retries=3)
    assert payload["hourly"]["time"] == ["2026-09-01T00:00"]
    assert session.get.call_count == 2


def test_watermark_persistence_roundtrip():
    with tempfile.TemporaryDirectory() as tmpdir:
        wm_path = Path(tmpdir) / "watermark.json"
        initial = load_watermark(wm_path)
        assert initial["cities"] == {}

        save_watermark({"cities": {"JKT": {"last_date": "2026-11-30"}}}, wm_path)
        loaded = load_watermark(wm_path)
        assert loaded["cities"]["JKT"]["last_date"] == "2026-11-30"
        assert loaded["updated_at_utc"] is not None
