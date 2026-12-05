# Arsitektur Sistem Pipeline Kualitas Udara & Cuaca

## Aliran Data End-to-End

1. **Ingestion Layer (`src/ingestion/openmeteo_ingestor.py`)**
   - Mengonsumsi dua endpoint Open-Meteo (`air-quality` dan `archive`).
   - Memecah rentang waktu menjadi window 14 hari (paginated chunks), menerapkan jeda rate limit, timeout 20 detik, serta exponential backoff retry.
   - Menggunakan checkpoint incremental (`data/state/watermark.json`) untuk mencegah re-fetch dan duplikasi data, lalu menyimpan snapshot mentah ke `data/raw/*.parquet`.

2. **Validation & Quarantine Layer (`src/validation/`)**
   - Menggabungkan data Air Quality dan Weather per `(city_id, observation_time)`.
   - Menerapkan Pydantic schema contract (`MergedAirQualityContract`) untuk kolom wajib dan batas fisika atmosfer.
   - Record cacat atau duplikat diisolasi ke `data/quarantine/quarantined_records.parquet` lengkap dengan alasan penolakan (`rejection_reason`).

3. **Transformation Layer (`src/transformation/transform_weather_aq.py`)**
   - Digerakkan oleh Polars (`pm2_5_lag_1h`, `pm2_5_rolling_6h`, `pm_ratio`, `temp_humidity_index`, `aqi_category_id`) serta membandingkan benchmark kecepatan terhadap Pandas.
   - Menghasilkan statistik dampak cleaning sebelum vs sesudah pada `data/processed/cleaning_impact_report.json`.

4. **Analytical Storage Layer (`src/modeling/warehouse_loader.py`)**
   - Star Schema pada DuckDB (`data/warehouse/airquality_dw.duckdb`) dengan 3 tabel dimensi (`dim_city`, `dim_date`, `dim_aqi_category`) dan 1 tabel fakta (`fact_air_quality_hourly`).
   - Pemuatan idempotent (`DELETE` + `INSERT`) diikuti assertion *unique*, *not-null*, dan *foreign key integrity*.

5. **Analytics, Monitoring & Orchestration (`dags/`, `src/analytics/`, `dashboard/`)**
   - Apache Airflow DAG `airquality_end_to_end_pipeline` (`@daily`) dengan 6 task, retries, `task_retry_callback`, `task_failure_callback`, dan webhook Discord/Slack (`src/common/notifications.py`).
   - Model `RandomForestRegressor` memprediksi `pm2_5` jam berikutnya ($t+1$) pada split kronologis 80/20 serta `IsolationForest` mendeteksi anomali multivariat, tersaji di `notebooks/01_eda_and_modeling.ipynb` dan **Streamlit Dashboard** (`dashboard/app.py`).

