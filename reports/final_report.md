# LAPORAN PROYEK AKHIR
# END-TO-END AIR QUALITY & METEOROLOGICAL DATA PROCESSING WORKFLOW

**Dosen Pengampu:** Pak Isbat Uzzin Nadhori S.Kom., M.T  
**Mata Kuliah:** Praktikum Data Processing Workflow  
**Program Studi:** D4 Sains Data Terapan  
**Departemen:** Teknik Informatika dan Komputer  
**Institusi:** Politeknik Elektronika Negeri Surabaya (PENS)  

**Identitas Mahasiswa:**
- **Nama:** Adnan Oktar
- **NRP:** 3324600039
- **Kelas:** D4 Sains Data Terapan B
- **Repository GitHub:** `https://github.com/Bejochan/airquality-data-workflow`

---

## 3. Deskripsi Tugas, Topik, dan Dokumentasi Sumber Dataset

Proyek akhir ini membangun sistem **Data Processing Workflow end-to-end** pada domain Lingkungan dan Iklim dengan topik pemantauan, validasi kualitas, pemodelan gudang data dimensional, prediksi `PM2.5` jam berikutnya ($t+1$h), serta deteksi anomali polusi udara pada lima kota besar di Indonesia (**Jakarta, Surabaya, Bandung, Semarang, dan Medan**).

| Atribut Metadata Dataset | Rincian Sumber Data Publik Terverifikasi |
|---|---|
| Tautan Sumber Utama 1 | Open-Meteo Air Quality API (`https://air-quality-api.open-meteo.com/v1/air-quality`) |
| Tautan Sumber Utama 2 | Open-Meteo Historical Weather Archive (`https://archive-api.open-meteo.com/v1/archive`) |
| Pemilik / Penerbit | Open-Meteo / Copernicus Atmosphere Monitoring Service (CAMS) & ERA5 Reanalysis |
| Lisensi / Ketentuan | Creative Commons Attribution 4.0 International (**CC BY 4.0**) |
| Tanggal Akses / Unduh | `2026-12-05` (Live HTTP API pagination 35 windows) |
| Periode Data | `2026-09-01` s.d. `2026-11-30` (91 hari penuh, zona waktu `Asia/Jakarta`) |
| Unit Observasi | 1 baris = 1 jam pengamatan atmosfer per kota (total **10.920** baris nyata) |
| Keterbatasan Dataset | Data berbasis grid model atmosfer (~10-40 km), bukan pembacaan sensor titik di pinggir jalan; akurasi prediksi bergantung pada kestabilan pola diurnal historis. |

---

## 4. Persyaratan Teknis dan Implementasi Sistem

### 4.A Perancangan arsitektur

Arsitektur sistem mengikuti pola lakehouse bertingkat:
1. **Open-Meteo Public APIs** $\rightarrow$
2. **Raw Parquet Layer + Watermark JSON** $\rightarrow$
3. **Validation & Quarantine Gate** (Pydantic) $\rightarrow$
4. **Polars Transformation & Feature Engineering** $\rightarrow$
5. **DuckDB Star Schema Warehouse** $\rightarrow$
6. **Random Forest Regressor + Isolation Forest + Streamlit Dashboard & Notebook Analitik**.

### 4.B Data ingestion

Modul `src/ingestion/openmeteo_ingestor.py` memecah rentang 91 hari menjadi window 14 hari per kota (`build_date_chunks`) sehingga menghasilkan 35 window permintaan paginasi (70 request HTTP ke kedua API). Fungsi `fetch_with_retry` menangani HTTP `429` (`Retry-After`), error `5xx`, dan timeout menggunakan exponential backoff.

**Verifikasi Watermark & Idempotensi:** Eksekusi penuh (`--no-watermark`) menarik 10.920 baris Air Quality dan 10.920 baris Weather ke `data/raw/*.parquet` dalam **57,11 detik**. Saat dijalankan ulang dengan watermark aktif (`data/state/watermark.json`), 35 window dilewati otomatis (`windows_fetched=0`, `windows_skipped_watermark=35`), durasi turun menjadi **5,52 detik**, dan jumlah baris warehouse bertahan di **10.920** tanpa duplikasi.

### 4.C Data quality dan transformasi

Kontrak data diimplementasikan lewat `MergedAirQualityContract` (`src/validation/data_contract.py`). Untuk menguji gate karantina, disisipkan 3 record cacat terkendali (`--inject-probes`).

- **Dampak Cleaning terhadap Analisis:** Dari 10.923 baris masuk, **10.920** lolos kontrak dan **3** record cacat (`0,027%`) terisolasi ke `data/quarantine/quarantined_records.parquet` dengan alasan jelas (format waktu + `pm10 < 0`, `city_id UNKNOWN`, dan duplikat kunci). Pembersihan memastikan rata-rata `pm2_5` bersih berada di **60,274 ug/m3**, maksimum **252,4 ug/m3**, rata-rata `us_aqi` **142,917**, serta **0** sel kosong tersisa.
- **Benchmark Polars vs Pandas:** Pada pengujian skala **109.200 baris** (`data/metrics/benchmark_results.json`), Polars Lazy (**2,37 ms**) mencatat percepatan **11,78x** lebih cepat dibanding Pandas Eager (**27,91 ms**).

### 4.D Penyimpanan dan pemodelan data

Gudang data `data/warehouse/airquality_dw.duckdb` dibangun memakai Star Schema (`sql/01_create_star_schema.sql`):
- Tabel Dimensi: `dim_city` (5 baris), `dim_date` (91 baris), `dim_aqi_category` (6 baris).
- Tabel Fakta: `fact_air_quality_hourly` (**10.920 baris** dengan `fact_id` deterministik SHA-1).
- Seluruh *assertion* integritas (0 duplikat PK, 0 null FK, 0 orphan FK) terpenuhi 100%.

### 4.E Orkestrasi workflow

DAG `airquality_end_to_end_pipeline` (`dags/airquality_pipeline_dag.py`) dijadwalkan `@daily` dengan 6 task terpisah yang saling bergantung secara ketat (`t1_extract >> t2_validate >> t3_transform >> t4_load >> t5_ml >> t6_sla`), `retries=2`, serta dukungan eksekusi manual dan idempotent.

### 4.F Testing, lineage, monitoring, dan alerting

Notifikasi error/retry dicatat melalui `src/common/notifications.py` (`task_retry_callback`, `task_failure_callback`, `dag_failure_callback`) ke Slack/Discord serta audit log lokal `data/metrics/alert_history.jsonl` tanpa mencetak URL rahasia. Ketika `--simulate-failure` dijalankan, sistem gagal secara terkendali (`exit code 1`), menulis event gagal ke `run_history.csv` dan `alert_history.jsonl`, lalu pulih kembali menjadi `SUCCESS` pada eksekusi recovery (total histori: 4 run, 1 gagal, failure rate **25,0%**).

### 4.H CI/CD dan deployment

Workflow `.github/workflows/ci.yml` menjalankan `black --check .`, `flake8 .` (`0` pelanggaran), serta `pytest tests/ -v` (**12/12 PASSED** meliputi unit test ingestion, transformasi, ML pipeline, data contract tests, dan DAG integrity tests), dilanjutkan build verifikasi Docker pada job `deploy-smoke-check`. Layanan multi-kontainer disiapkan di `docker-compose.yml`.

### 4.I Analisis Sains Data

![Perbandingan PM2.5 per Kota](figures/fig1_city_pm25_distribution.png)

- **Perbandingan 5 Kota (Query Q1):** Jakarta memiliki konsentrasi rata-rata `pm2_5` tertinggi (**93,49 ug/m3**, maks **252,4**, US AQI **180,18**, 100% jam > AQI 100), diikuti Bandung (**86,30 ug/m3**, 100%), Surabaya (**43,85 ug/m3**, 66,12%), Semarang (**39,14 ug/m3**, 74,86%), dan Medan (**38,60 ug/m3**, 52,01%).

![Pola Diurnal dan Dampak Hujan](figures/fig2_diurnal_and_weather_impact.png)

- **Pola Diurnal & Dampak Hujan (Query Q3):** Konsentrasi memuncak di pagi hari sekitar 06:00 WIB lalu menurun di siang hari akibat pencampuran vertikal udara. Kondisi hujan (*wet scavenging*) menurunkan rata-rata PM2.5 hari kerja dari **65,19 ug/m3** (kering) menjadi **48,42 ug/m3** (hujan), serta turun ke **43,49 ug/m3** pada akhir pekan berhujan.

![Prediksi Random Forest PM2.5](figures/fig3_ml_forecast_and_importance.png)

- **Model Prediksi ($t+1$h `pm2_5`):** Pada split kronologis 80:20 (`8.730` train / `2.185` test, cutoff `2026-11-12 18:00:00`), `RandomForestRegressor` mencapai MAE **5,313 ug/m3**, RMSE **8,666 ug/m3**, dan **$R^2$ 0,9408** (jauh lebih baik daripada *Persistence Baseline*: MAE **7,043**, RMSE **12,329**).

![Deteksi Anomali Isolation Forest](figures/fig4_anomaly_detection_scatter.png)

- **Deteksi Anomali Multivariat:** `IsolationForest(contamination=0.025)` mendeteksi **273 jam anomali (2,50%)**. Anomali tertinggi terjadi di Jakarta pada `2026-10-13 06:00:00` (`pm2_5 = 252,4 ug/m3`, `us_aqi = 222`, `wind_speed_10m = 3,6 km/h`).

---

## 5. Luaran, Evaluasi Performa, Keterbatasan, dan Rekomendasi

- **Evaluasi Performa:** Ingestion penuh 5 kota memakan waktu 57,11 detik, incremental watermark run hanya **5,52 detik**, Polars Lazy lebih cepat **11,78x** dibanding Pandas pada 109.200 baris, dan model ML menekan RMSE prediksi sebesar **29,7%** dibanding baseline.
- **Keterbatasan:** Data Open-Meteo memiliki resolusi grid ~10-40 km (bukan sensor jalan lokal); model saat ini berfokus pada horizon 1 jam ke depan ($t+1$h); dan webhook eksternal belum dihubungkan ke URL rahasia produksi.
- **Rekomendasi:** Mengintegrasikan kalibrasi stasiun darat KLHK/ISPU, menambahkan retraining otomatis mingguan pada Airflow bila error drift meningkat, serta mengonfigurasi webhook URL tim pada berkas `.env`.

| No. | Komponen Luaran | Lokasi Artefak |
|---|---|---|
| 1 | Repository Git | `https://github.com/Bejochan/airquality-data-workflow` |
| 2 | README | `README.md` |
| 3 | Diagram Arsitektur | `docs/architecture.md` |
| 4 | DAG Workflow | `dags/airquality_pipeline_dag.py` |
| 5 | Sampel Data & Dokumentasi | `data/sample/*.csv`, `docs/data_dictionary.md` |
| 6 | Kode ETL, DW & ML | `src/` (`ingestion`, `validation`, `transformation`, `modeling`, `analytics`) |
| 7 | Unit & DQ Tests | `tests/` (12/12 PASSED) |
| 8 | Monitoring & Alerting | `data/metrics/*.json`, `run_history.csv`, `alert_history.jsonl` |
| 9 | CI/CD & Deployment | `.github/workflows/ci.yml`, `Dockerfile`, `docker-compose.yml` |
| 10 | Laporan Akhir | `reports/final_report.md` & `Laprak_Proyek_Akhir_Adnan_Oktar.pdf` |
| 11 | Demo & Visualisasi | `dashboard/app.py`, `notebooks/01_eda_and_modeling.ipynb`, Video Demo |

---

## 7. Sesi Demo dan Tautan Video Demo

- **Tautan Video Demo (Camera-On, Minggu ke-17):** `[LINK_VIDEO_DEMO_DIISI_SETELAH_REKAMAN]`

Skenario video demo berurutan mencakup:
1. Menjalankan / *re-run* pipeline dari awal (`python -m src.pipeline_runner --inject-probes`).
2. Menunjukkan data mentah Parquet, karantina, transformasi, dan DuckDB Star Schema.
3. Menjelaskan insight EDA, prediksi Random Forest, dan deteksi anomali lewat Jupyter Notebook & Streamlit (`streamlit run dashboard/app.py`).
4. Memicu kegagalan aman (`python -m src.pipeline_runner --simulate-failure`), menunjukkan log/alert, dan melakukan pemulihan.
5. Menunjukkan hasil `flake8 .`, `pytest tests/ -v`, serta konfigurasi GitHub Actions `.github/workflows/ci.yml`.

