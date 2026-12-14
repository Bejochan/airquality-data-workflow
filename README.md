# Air Quality & Meteorological Data Processing Workflow

Pipeline data *end-to-end* untuk pengumpulan, validasi kontrak kualitas, transformasi *feature engineering*, pemodelan gudang data DuckDB Star Schema, serta prediksi dan deteksi anomali kualitas udara per jam di 5 kota besar Indonesia.

- **Repository:** `https://github.com/Bejochan/airquality-data-workflow`
- **Panduan Desain Dashboard:** [DESIGN.md](DESIGN.md) | **Arsitektur:** [docs/architecture.md](docs/architecture.md) | **Kamus Data:** [docs/data_dictionary.md](docs/data_dictionary.md) | **Laporan Teknis:** [reports/final_report.md](reports/final_report.md)

---

## 1. Masalah & Pertanyaan Analitik

Kualitas udara perkotaan di Indonesia berfluktuasi tajam mengikuti jam aktivitas harian dan kondisi cuaca. Pipeline *end-to-end* ini mengumpulkan, memvalidasi, membersihkan, memodelkan ke Star Schema, dan menganalisis data kualitas udara serta meteorologi per jam di 5 kota besar Indonesia (**Jakarta, Surabaya, Bandung, Semarang, Medan**) untuk menjawab:

1. Kota mana yang mencatat rata-rata `pm2_5` dan proporsi jam tidak sehat (`us_aqi > 100`) tertinggi selama periode pengamatan?
2. Bagaimana pola diurnal 24 jam serta dampak curah hujan (*wet scavenging*) terhadap konsentrasi `pm2_5` pada hari kerja dan akhir pekan?
3. Seberapa akurat model *Machine Learning* memprediksi konsentrasi `pm2_5` satu jam ke depan ($t+1$h) tanpa *data leakage*?
4. Observasi jam dan kondisi cuaca apa yang terdeteksi sebagai anomali polusi multivariat ekstrem?

---

## 2. Dataset Publik, Lisensi, & Keterbatasan

| Atribut | Rincian |
|---|---|
| **Sumber API 1** | Open-Meteo Air Quality API (`https://air-quality-api.open-meteo.com/v1/air-quality`) — CAMS |
| **Sumber API 2** | Open-Meteo Historical Weather Archive (`https://archive-api.open-meteo.com/v1/archive`) — ERA5 |
| **Lisensi** | Creative Commons Attribution 4.0 International (**CC BY 4.0**) |
| **Tanggal Akses** | `2026-12-05` (35 window paginasi 14 hari / 70 HTTP request) |
| **Periode & Unit** | `2026-09-01` s.d. `2026-11-30` (`Asia/Jakarta`), **10.920 baris** (1 baris = 1 jam/kota $\times$ 5 kota) |
| **Sampel Repo** | `data/sample/aq_sample.csv` & `data/sample/weather_sample.csv` (120 baris Bandung aman-publik) |
| **Keterbatasan** | Data berasal dari model grid atmosfer (~10–40 km), bukan sensor pinggir jalan; model regresi difokuskan pada horizon $t+1$ jam. |

---

## 3. Arsitektur & Stack Teknologi

```text
Open-Meteo APIs (CAMS & ERA5)
  --> Raw Parquet + watermark.json (Incremental, retry/backoff)
  --> Pydantic Validation & Quarantine Gate (quarantined_records.parquet)
  --> Polars Transformation & Benchmark (lag, rolling 6h, THI, US AQI)
  --> DuckDB Star Schema (dim_city, dim_date, dim_aqi_category, fact_air_quality_hourly)
  --> RandomForest (t+1h) + IsolationForest --> Charts, Notebook, & Streamlit Dashboard
```

- **Ingestion & Kontrak Data:** `requests`, `pyarrow`, `pydantic` (`MergedAirQualityContract`)
- **Transformasi & Analytical Warehouse:** `polars` (Lazy/Eager API), `duckdb` (Star Schema + integritas FK/PK)
- **Orkestrasi & Deployment:** `Apache Airflow 2.10.5`, `PostgreSQL 15`, `Docker` & `Docker Compose`
- **Analisis & Visualisasi:** `scikit-learn`, `matplotlib`, `seaborn`, `altair`, `streamlit`, Jupyter Notebook
- **Kualitas Kode & CI/CD:** `black`, `flake8`, `pytest`, GitHub Actions (`.github/workflows/ci.yml`)

---

## 4. Cara Instalasi & Menjalankan (Manual dan Terjadwal)

### A. Persiapan Lingkungan Lokal & Pipeline CLI (Manual)
```powershell
pip install -r requirements.txt -r requirements-dev.txt
Copy-Item .env.example .env

# Jalankan penuh dari API (abaikan watermark) + uji 3 record karantina
python -m src.pipeline_runner --no-watermark --inject-probes

# Jalankan rerun cepat dengan watermark aktif (melewati window yang sudah terunduh)
python -m src.pipeline_runner --inject-probes
```
*(Jangan simpan kredensial asli di Git; `.env` sudah dikecualikan di `.gitignore`.)*

### B. Orkestrasi Apache Airflow (Terjadwal & Manual) + Streamlit via Docker Compose
```powershell
Copy-Item .env.example .env
docker compose up -d --build
```
- **Airflow Web UI (`http://localhost:8080`, login `airflow` / `airflow`):**
  - **Terjadwal otomatis:** DAG `airquality_end_to_end_pipeline` aktif dengan `schedule_interval="@daily"` (`catchup=False`, `retries=2`, dependensi 6 task: `extract_openmeteo_api >> validate_data_contract >> transform_and_feature_engineering >> load_duckdb_star_schema >> train_ml_and_detect_anomalies >> evaluate_sla_and_lineage`).
  - **Trigger manual:** klik tombol **Trigger DAG** pada UI atau via CLI `docker exec aq-airflow-webserver airflow dags trigger airquality_end_to_end_pipeline`.
- **Dashboard Streamlit (`http://localhost:8501`):** otomatis berjalan melalui container `aq-streamlit-dashboard` (atau jalankan lokal tanpa Docker lewat `streamlit run dashboard/app.py`).

### C. Simulasi Kegagalan, Alerting, & Pengujian
```powershell
# Simulasi kegagalan aman (mencatat failed ke run_history.csv & alert CRITICAL ke alert_history.jsonl)
python -m src.pipeline_runner --simulate-failure
# Pemulihan kembali normal
python -m src.pipeline_runner --inject-probes

# Pengujian linter, unit, data contract, dan DAG integrity
flake8 .
pytest tests/ -v
```

---

## 5. Alur CI/CD (Commit/Push sampai Deployment)

Setiap `git push` atau *Pull Request* ke branch `main` memicu workflow [ci.yml](.github/workflows/ci.yml):
1. **Job 1 — `validate-and-test` (`ubuntu-latest`, Python `3.11`):** memeriksa gaya kode (`black --check .`, `flake8 .`) serta menjalankan seluruh 12 suite `pytest tests/ -v` (unit test ingestion/transformasi/ML, data contract test, dan DAG AST integrity test).
2. **Job 2 — `deploy-smoke-check` (`needs: validate-and-test`, branch `main`):** memvalidasi `docker compose config -q`, membangun image Docker dari `Dockerfile`, lalu menjalankan smoke test `python -m src.pipeline_runner --sample-mode` di dalam container bersih tanpa kredensial rahasia.

---

## 6. Ringkasan Hasil Utama

- **Ingestion & Idempotensi:** Penarikan penuh selesai dalam `57,11 detik` (`10.920` baris); rerun dengan watermark turun menjadi `5,52 detik` (`35` window dilewati) dengan baris warehouse tetap `10.920`.
- **Validasi & Optimasi:** Dari `10.923` baris masuk dengan 3 probe cacat (`--inject-probes`), `3` baris terisolasi ke karantina (`0,027%`) dan `10.920` lolos bersih (`0` sel kosong). Pada uji benchmark `109.200` baris, Polars Lazy (`2,37 ms`) lebih cepat `11,78x` dibanding Pandas Eager (`27,91 ms`).
- **Temuan Kualitas Udara & ML:** Jakarta rata-rata `pm2_5` tertinggi (`93,49 ug/m3`, maks `252,4`), diikuti Bandung (`86,30`), Surabaya (`43,85`), Semarang (`39,14`), dan Medan (`38,60`). Hujan menurunkan rata-rata PM2.5 hari kerja dari `65,19` menjadi `48,42 ug/m3`. `RandomForestRegressor` (split kronologis 80:20) mencapai MAE `5,313 ug/m3`, RMSE `8,666 ug/m3`, dan $R^2$ `0,9408` (vs Baseline RMSE `12,329`), serta `IsolationForest` mendeteksi `273` jam anomali (`2,50%`).
