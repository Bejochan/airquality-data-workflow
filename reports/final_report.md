# Air Quality & Meteorological Data Pipeline — Technical Report

Laporan teknis implementasi sistem pengolahan data *end-to-end*, validasi kualitas data, pemodelan gudang data dimensional, peramalan `PM2.5` ($t+1$ jam), dan deteksi anomali multivariat untuk lima kota besar di Indonesia (**Jakarta, Surabaya, Bandung, Semarang, dan Medan**).

- **Repository:** `https://github.com/Bejochan/airquality-data-workflow`
- **Cakupan Waktu:** `2026-09-01` s.d. `2026-11-30` (`Asia/Jakarta`, 91 hari penuh, 10.920 observasi per jam)

---

## 1. Ringkasan Eksekutif & Pertanyaan Analitik

Fluktuasi polusi udara perkotaan dipengaruhi erat oleh pola aktivitas harian dan variabel cuaca seperti curah hujan serta kecepatan angin. Sistem ini mengotomasi alur pengumpulan data meteorologi dan kualitas udara publik untuk menjawab empat pertanyaan utama:

1. Kota mana yang memiliki konsentrasi `pm2_5` tertinggi dan proporsi jam tidak sehat (`us_aqi > 100`) terbesar selama periode pengamatan?
2. Bagaimana pola diurnal 24 jam dan pengaruh curah hujan (*wet scavenging*) terhadap tingkat `pm2_5` di hari kerja versus akhir pekan?
3. Seberapa akurat model *Machine Learning* memprediksi konsentrasi `pm2_5` satu jam ke depan ($t+1$h) tanpa kebocoran data (*data leakage*)?
4. Kombinasi kondisi jam dan meteorologi apa saja yang memicu kejadian anomali polusi ekstrem?

---

## 2. Sumber Dataset Publik & Keterbatasan

| Atribut Metadata | Rincian |
|---|---|
| **API Kualitas Udara** | Open-Meteo Air Quality API (`https://air-quality-api.open-meteo.com/v1/air-quality`) |
| **API Cuaca Historis** | Open-Meteo Historical Weather Archive (`https://archive-api.open-meteo.com/v1/archive`) |
| **Penyedia Model** | Open-Meteo / Copernicus Atmosphere Monitoring Service (CAMS) & ERA5 Reanalysis |
| **Lisensi** | Creative Commons Attribution 4.0 International (**CC BY 4.0**) |
| **Tanggal Penarikan** | `2026-12-05` (35 window paginasi 14 hari / 70 HTTP request) |
| **Unit Observasi** | 1 baris = 1 jam pengamatan per kota (`10.920` baris nyata di 5 kota) |
| **Keterbatasan** | Data berasal dari grid model atmosfer (~10–40 km), bukan pembacaan sensor titik di tepi jalan; horizon prediksi berfokus pada 1 jam ke depan ($t+1$h). |

---

## 3. Arsitektur, Ingestion, Kualitas Data, & Gudang Data

### 3.1 Aliran Pipeline End-to-End
1. **Open-Meteo APIs** $\rightarrow$ 2. **Raw Parquet Layer + Watermark JSON** (`data/raw/*.parquet`, `data/state/watermark.json`) $\rightarrow$ 3. **Pydantic Validation & Quarantine Gate** (`MergedAirQualityContract`) $\rightarrow$ 4. **Polars Feature Engineering & Benchmark** $\rightarrow$ 5. **DuckDB Star Schema Warehouse** $\rightarrow$ 6. **Random Forest + Isolation Forest + Streamlit Dashboard & Notebook**.

### 3.2 Incremental Ingestion & Watermark
Modul `src/ingestion/openmeteo_ingestor.py` memecah rentang 91 hari menjadi window 14 hari per kota (`build_date_chunks`) dengan mekanisme backoff retry pada HTTP `429`, `5xx`, dan timeout (`fetch_with_retry`).
- Eksekusi penuh (`--no-watermark`) menarik 10.920 baris Air Quality dan 10.920 baris Weather dalam **57,11 detik**.
- Eksekusi rerun dengan watermark aktif melewati 35 window yang sudah terunduh (`windows_fetched=0`, `windows_skipped_watermark=35`) sehingga durasi turun menjadi **5,52 detik** tanpa duplikasi di warehouse.

### 3.3 Validasi Kontrak & Benchmark Polars vs Pandas
Kontrak `MergedAirQualityContract` (`src/validation/data_contract.py`) menyaring seluruh tipe data, batas domain atmosfer, dan kunci komposit unik `(city_id, observation_time)`:
- **Hasil Uji Karantina (`--inject-probes`):** Dari 10.923 baris masuk, **10.920** lolos dan **3** record invalid (`0,027%`) terisolasi ke `data/quarantine/quarantined_records.parquet` (format timestamp + `pm10 < 0`, `city_id UNKNOWN`, dan duplikat kunci). Data bersih mencatat rata-rata `pm2_5` **60,274 ug/m3**, maksimum **252,4 ug/m3**, rata-rata `us_aqi` **142,917**, serta **0** sel kosong.
- **Performa Transformasi:** Pada pengujian **109.200 baris** (`data/metrics/benchmark_results.json`), Polars Lazy (**2,37 ms**) mencatat percepatan **11,78x** dibanding Pandas Eager (**27,91 ms**).

### 3.4 Pemodelan Star Schema DuckDB
Gudang data `data/warehouse/airquality_dw.duckdb` (`sql/01_create_star_schema.sql`) terdiri atas `dim_city` (5 baris), `dim_date` (91 baris), `dim_aqi_category` (6 baris), dan `fact_air_quality_hourly` (**10.920 baris** dengan `fact_id` deterministik SHA-1) dengan 0 duplikat PK, 0 null FK, dan 0 orphan FK.

---

## 4. Orkestrasi, Observabilitas, & CI/CD

- **Orkestrasi Airflow:** DAG `airquality_end_to_end_pipeline` (`dags/airquality_pipeline_dag.py`, jadwal `@daily`, `retries=2`) merangkai 6 task terstruktur (`extract_openmeteo_api >> validate_data_contract >> transform_and_feature_engineering >> load_duckdb_star_schema >> train_ml_and_detect_anomalies >> evaluate_sla_and_lineage`).
- **Monitoring, Alerting, & Pemulihan:** Modul `src/common/notifications.py` menangani callback retry/failure menuju Slack/Discord via variabel `.env` tanpa hardcoded secret, serta mencatat log terstruktur ke `data/metrics/alert_history.jsonl` dan `run_history.csv`. Pada uji kegagalan terkendali (`--simulate-failure`), kegagalan tercatat bersih sebelum tahap load warehouse (`exit code 1`) dan langsung pulih ke `SUCCESS` pada eksekusi ulang.
- **CI/CD GitHub Actions (`.github/workflows/ci.yml`):** Setiap push/PR ke `main` mengeksekusi pemeriksaan gaya kode (`black --check .`, `flake8 .`), 12 suite test otomatis (`pytest tests/ -v`), validasi konfigurasi `docker compose`, Docker image build, dan smoke run `--sample-mode`.

---

## 5. Hasil Analisis Sains Data & Pemodelan ML

Seluruh visualisasi statis dan interaktif bersumber langsung dari tabel fakta `fact_air_quality_hourly` (`airquality_dw.duckdb`), disajikan melalui notebook `notebooks/01_eda_and_modeling.ipynb` dan dashboard Streamlit + Altair (`dashboard/app.py`).

![Perbandingan PM2.5 per Kota](figures/fig1_city_pm25_distribution.png)

- **Perbandingan 5 Kota:** Jakarta memiliki rata-rata `pm2_5` tertinggi (**93,49 ug/m3**, maks **252,4**, US AQI **180,18**, 100% jam > AQI 100), diikuti Bandung (**86,30 ug/m3**, 100%), Surabaya (**43,85 ug/m3**, 66,12%), Semarang (**39,14 ug/m3**, 74,86%), dan Medan (**38,60 ug/m3**, 52,01%).

![Pola Diurnal dan Dampak Hujan](figures/fig2_diurnal_and_weather_impact.png)

- **Pola Diurnal & Dampak Hujan:** Konsentrasi memuncak di pagi hari sekitar 06:00 WIB lalu menurun pada siang hari seiring pencampuran atmosfer vertikal. Kondisi hujan (*wet scavenging*) menurunkan rata-rata `pm2_5` hari kerja dari **65,19 ug/m3** (kering) menjadi **48,42 ug/m3** (hujan), serta turun menjadi **43,49 ug/m3** pada akhir pekan berhujan.

![Prediksi Random Forest PM2.5](figures/fig3_ml_forecast_and_importance.png)

- **Prediksi $t+1$h `pm2_5` (`RandomForestRegressor`):** Menggunakan pemisahan kronologis 80:20 (`8.730` train / `2.185` test, cutoff `2026-11-12 18:00:00`), model menghasilkan **MAE 5,313 ug/m3**, **RMSE 8,666 ug/m3**, dan **$R^2$ 0,9408** (menekan RMSE sebesar **29,7%** dibanding *Persistence Baseline* dengan MAE **7,043** dan RMSE **12,329**).

![Deteksi Anomali Isolation Forest](figures/fig4_anomaly_detection_scatter.png)

- **Deteksi Anomali (`IsolationForest`, `contamination=0.025`):** Mengidentifikasi **273 jam anomali (2,50%)**. Puncak anomali tertinggi terjadi di Jakarta pada `2026-10-13 06:00:00` (`pm2_5 = 252,4 ug/m3`, `us_aqi = 222`, `wind_speed_10m = 3,6 km/h`).

---

## 6. Evaluasi Performa, Keterbatasan, & Pengembangan Lanjutan

- **Evaluasi Performa:** Ingestion penuh selesai dalam 57,11 detik, incremental run ber-watermark **5,52 detik**, transformasi Polars Lazy **11,78x** lebih cepat daripada Pandas Eager pada 109.200 baris, dan model ML mereduksi RMSE **29,7%** di bawah baseline.
- **Keterbatasan Saat Ini:** Data Open-Meteo berbasis grid model (~10–40 km) sehingga tidak merefleksikan variasi mikro di tepi jalan; model regresi difokuskan pada horizon 1 jam ke depan ($t+1$h); dan notifikasi webhook eksternal bergantung pada konfigurasi URL di `.env`.
- **Rencana Pengembangan:** Kalibrasi tambahan terhadap sensor pemantauan darat lokal, penjadwalan retraining otomatis apabila error drift meningkat, serta ekspansi prediksi multi-horizon ($t+3$h, $t+6$h, $t+24$h).
