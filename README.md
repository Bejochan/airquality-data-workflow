# Air Quality & Meteorological Data Processing Workflow

Proyek Akhir Praktikum **Data Processing Workflow** (D4 Sains Data Terapan B, Politeknik Elektronika Negeri Surabaya) oleh **Adnan Oktar (NRP: 3324600039)**.

Repository target: `https://github.com/Bejochan/airquality-data-workflow`

## Masalah Analitik & Dataset Publik
Pipeline end-to-end ini mengumpulkan, memvalidasi, membersihkan, memodelkan dalam Star Schema, dan menganalisis data kualitas udara dan meteorologi per jam pada 5 kota besar Indonesia (**Jakarta, Surabaya, Bandung, Semarang, Medan**) selama 90+ hari (`2026-09-01` s.d. `2026-11-30`).

- **Sumber Data:** Open-Meteo Air Quality API (CAMS) & Open-Meteo Historical Weather Archive API (ERA5) — Lisensi **CC BY 4.0**.
- **Keluaran Analitik Utama:** Prediksi konsentrasi `pm2_5` ($t+1$ jam) menggunakan `RandomForestRegressor` (split kronologis tanpa leakage) serta deteksi anomali polusi multivariat menggunakan `IsolationForest`.

## Cara Instalasi & Menjalankan

### 1. Eksekusi Pipeline Lengkap (Lokal Python)
```powershell
pip install -r requirements.txt -r requirements-dev.txt
python -m src.pipeline_runner --no-watermark
```

### 2. Pengujian Terpadu (Format, Lint, Unit, DQ, DAG Tests)
```powershell
black --check .
flake8 .
pytest tests/ -v
```

### 3. Orkestrasi Apache Airflow & Streamlit Dashboard via Docker Compose
```powershell
Copy-Item .env.example .env
docker compose up -d --build
```
- **Airflow UI:** `http://localhost:8080` (`airflow` / `airflow`) -> Trigger DAG `airquality_end_to_end_pipeline`
- **Streamlit Dashboard:** `http://localhost:8501` (atau jalankan lokal dengan `streamlit run dashboard/app.py`)

### 4. Demonstrasi Skenario Kegagalan & Pemulihan
```powershell
python -m src.pipeline_runner --sample-mode --simulate-failure
python -m src.pipeline_runner --sample-mode --inject-probes
```

