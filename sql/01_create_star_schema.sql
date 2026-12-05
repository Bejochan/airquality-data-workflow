-- Star Schema DDL untuk DuckDB Analytical Warehouse

CREATE TABLE IF NOT EXISTS dim_city (
    city_id VARCHAR PRIMARY KEY,
    city_name VARCHAR NOT NULL,
    province VARCHAR NOT NULL,
    latitude DOUBLE NOT NULL,
    longitude DOUBLE NOT NULL,
    elevation_m DOUBLE NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_date (
    date_id INTEGER PRIMARY KEY,
    full_date DATE NOT NULL,
    year INTEGER NOT NULL,
    month INTEGER NOT NULL,
    day INTEGER NOT NULL,
    day_of_week INTEGER NOT NULL,
    is_weekend BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_aqi_category (
    aqi_category_id INTEGER PRIMARY KEY,
    category_name VARCHAR NOT NULL,
    min_aqi INTEGER NOT NULL,
    max_aqi INTEGER NOT NULL,
    health_advisory VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_air_quality_hourly (
    fact_id VARCHAR PRIMARY KEY,
    city_id VARCHAR NOT NULL REFERENCES dim_city(city_id),
    date_id INTEGER NOT NULL REFERENCES dim_date(date_id),
    aqi_category_id INTEGER NOT NULL REFERENCES dim_aqi_category(aqi_category_id),
    observation_time TIMESTAMP NOT NULL,
    hour_of_day INTEGER NOT NULL,
    pm2_5 DOUBLE NOT NULL,
    pm10 DOUBLE NOT NULL,
    carbon_monoxide DOUBLE,
    nitrogen_dioxide DOUBLE,
    sulphur_dioxide DOUBLE,
    ozone DOUBLE,
    european_aqi DOUBLE,
    us_aqi DOUBLE NOT NULL,
    temperature_2m DOUBLE NOT NULL,
    relative_humidity_2m DOUBLE NOT NULL,
    precipitation DOUBLE NOT NULL,
    wind_speed_10m DOUBLE NOT NULL,
    pm2_5_lag_1h DOUBLE NOT NULL,
    pm2_5_rolling_6h DOUBLE NOT NULL,
    pm_ratio DOUBLE NOT NULL,
    temp_humidity_index DOUBLE NOT NULL,
    predicted_pm2_5 DOUBLE,
    anomaly_score DOUBLE,
    is_anomaly BOOLEAN DEFAULT FALSE
);

