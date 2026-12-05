"""Loader idempotent ke DuckDB Star Schema dan penguji integritas relasional."""

import hashlib
from datetime import date

import duckdb
import pandas as pd

from src.common.config import (
    AQI_CATEGORIES,
    CITIES,
    DUCKDB_PATH,
    PROCESSED_PARQUET,
    SQL_DIR,
    ensure_directories,
)


def _deterministic_fact_id(city_id, observation_time):
    raw = f"{city_id}|{observation_time}".encode("utf-8")
    return hashlib.sha1(raw).hexdigest()[:20]


def load_star_schema(processed_df=None, db_path=DUCKDB_PATH):
    """Memuat dimensi dan fakta ke DuckDB secara idempotent dan uji integritas."""
    ensure_directories()
    if processed_df is None:
        processed_df = pd.read_parquet(PROCESSED_PARQUET)

    ddl_sql = (SQL_DIR / "01_create_star_schema.sql").read_text(encoding="utf-8")
    con = duckdb.connect(str(db_path))
    try:
        con.execute(ddl_sql)

        # 1. Populate dim_city (idempotent upsert)
        city_rows = pd.DataFrame(
            [
                {
                    "city_id": c.city_id,
                    "city_name": c.city_name,
                    "province": c.province,
                    "latitude": c.latitude,
                    "longitude": c.longitude,
                    "elevation_m": c.elevation_m,
                }
                for c in CITIES
            ]
        )
        con.execute("DELETE FROM fact_air_quality_hourly")
        con.execute("DELETE FROM dim_city")
        con.execute("DELETE FROM dim_date")
        con.execute("DELETE FROM dim_aqi_category")

        con.register("v_city", city_rows)
        con.execute("INSERT INTO dim_city SELECT * FROM v_city")

        # 2. Populate dim_aqi_category
        cat_rows = pd.DataFrame(
            [
                {
                    "aqi_category_id": cid,
                    "category_name": cname,
                    "min_aqi": lo,
                    "max_aqi": hi,
                    "health_advisory": adv,
                }
                for cid, cname, lo, hi, adv in AQI_CATEGORIES
            ]
        )
        con.register("v_cat", cat_rows)
        con.execute("INSERT INTO dim_aqi_category SELECT * FROM v_cat")

        # 3. Populate dim_date
        unique_dates = (
            processed_df[["date_id", "day_of_week", "is_weekend"]]
            .drop_duplicates(subset=["date_id"])
            .copy()
        )
        unique_dates["full_date"] = unique_dates["date_id"].apply(
            lambda x: date(int(str(x)[:4]), int(str(x)[4:6]), int(str(x)[6:8]))
        )
        unique_dates["year"] = unique_dates["full_date"].apply(lambda d: d.year)
        unique_dates["month"] = unique_dates["full_date"].apply(lambda d: d.month)
        unique_dates["day"] = unique_dates["full_date"].apply(lambda d: d.day)
        dim_date_df = unique_dates[
            [
                "date_id",
                "full_date",
                "year",
                "month",
                "day",
                "day_of_week",
                "is_weekend",
            ]
        ]
        con.register("v_date", dim_date_df)
        con.execute("INSERT INTO dim_date SELECT * FROM v_date")

        # 4. Prepare fact_air_quality_hourly
        fact_df = processed_df.copy()
        fact_df["fact_id"] = [
            _deterministic_fact_id(cid, obs)
            for cid, obs in zip(fact_df["city_id"], fact_df["observation_time"])
        ]
        fact_df["observation_time"] = pd.to_datetime(fact_df["observation_time"])
        if "predicted_pm2_5" not in fact_df.columns:
            fact_df["predicted_pm2_5"] = None
        if "anomaly_score" not in fact_df.columns:
            fact_df["anomaly_score"] = None
        if "is_anomaly" not in fact_df.columns:
            fact_df["is_anomaly"] = False

        cols_order = [
            "fact_id",
            "city_id",
            "date_id",
            "aqi_category_id",
            "observation_time",
            "hour_of_day",
            "pm2_5",
            "pm10",
            "carbon_monoxide",
            "nitrogen_dioxide",
            "sulphur_dioxide",
            "ozone",
            "european_aqi",
            "us_aqi",
            "temperature_2m",
            "relative_humidity_2m",
            "precipitation",
            "wind_speed_10m",
            "pm2_5_lag_1h",
            "pm2_5_rolling_6h",
            "pm_ratio",
            "temp_humidity_index",
            "predicted_pm2_5",
            "anomaly_score",
            "is_anomaly",
        ]
        fact_insert = fact_df[cols_order]
        con.register("v_fact", fact_insert)
        con.execute("INSERT INTO fact_air_quality_hourly SELECT * FROM v_fact")

        # 5. Run Data Warehouse integrity assertions
        dup_check = con.execute(
            "SELECT COUNT(*) - COUNT(DISTINCT fact_id) "
            "FROM fact_air_quality_hourly"
        ).fetchone()[0]
        null_check = con.execute(
            "SELECT COUNT(*) FROM fact_air_quality_hourly "
            "WHERE city_id IS NULL OR pm2_5 IS NULL OR date_id IS NULL"
        ).fetchone()[0]
        orphan_city = con.execute(
            "SELECT COUNT(*) FROM fact_air_quality_hourly f "
            "LEFT JOIN dim_city c ON f.city_id = c.city_id "
            "WHERE c.city_id IS NULL"
        ).fetchone()[0]
        orphan_date = con.execute(
            "SELECT COUNT(*) FROM fact_air_quality_hourly f "
            "LEFT JOIN dim_date d ON f.date_id = d.date_id "
            "WHERE d.date_id IS NULL"
        ).fetchone()[0]
        orphan_cat = con.execute(
            "SELECT COUNT(*) FROM fact_air_quality_hourly f "
            "LEFT JOIN dim_aqi_category a ON f.aqi_category_id = a.aqi_category_id "
            "WHERE a.aqi_category_id IS NULL"
        ).fetchone()[0]

        checks = (dup_check, null_check, orphan_city, orphan_date, orphan_cat)
        if any(x != 0 for x in checks):
            raise AssertionError(
                f"Warehouse assertion failed: dup={dup_check}, null={null_check}, "
                f"orphan=({orphan_city},{orphan_date},{orphan_cat})"
            )

        summary_city = con.execute(
            """
            SELECT c.city_name, COUNT(*) AS obs_count,
                   ROUND(AVG(f.pm2_5), 2) AS avg_pm2_5,
                   ROUND(AVG(f.us_aqi), 2) AS avg_us_aqi
            FROM fact_air_quality_hourly f
            JOIN dim_city c ON f.city_id = c.city_id
            GROUP BY c.city_name
            ORDER BY avg_pm2_5 DESC
            """
        ).fetchdf()

        return {
            "db_path": str(db_path),
            "fact_rows": int(len(fact_insert)),
            "dim_city_rows": int(len(city_rows)),
            "dim_date_rows": int(len(dim_date_df)),
            "dim_aqi_category_rows": int(len(cat_rows)),
            "assertions_passed": True,
            "city_summary": summary_city.to_dict(orient="records"),
        }
    finally:
        con.close()
