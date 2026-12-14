# Data Dictionary & Kontrak Data

## 1. Sumber Data Publik

- **Air Quality API:** `https://air-quality-api.open-meteo.com/v1/air-quality` (ECMWF / CAMS)
- **Weather Archive API:** `https://archive-api.open-meteo.com/v1/archive` (ERA5 Reanalysis)
- **Lisensi:** CC BY 4.0 (Open-Meteo)
- **Periode Data:** `2026-09-01` s.d. `2026-11-30` (zona waktu `Asia/Jakarta`)

---

## 2. Skema Tabel Fakta (`fact_air_quality_hourly` — 25 Kolom)

Definisi lengkap sesuai DDL [sql/01_create_star_schema.sql](../sql/01_create_star_schema.sql) dan kontrak Pydantic [src/validation/data_contract.py](../src/validation/data_contract.py):

| No | Kolom | Tipe DuckDB | Sumber / Aturan Kontrak Data & Makna |
|---|---|---|---|
| 1 | `fact_id` | `VARCHAR` (PK) | Hash SHA-1 deterministik 20 karakter dari `(city_id, observation_time)` |
| 2 | `city_id` | `VARCHAR` (FK) | `NOT NULL`, referensi `dim_city(city_id)` (`JKT`, `SBY`, `BDG`, `SMG`, `MDN`) |
| 3 | `date_id` | `INTEGER` (FK) | `NOT NULL`, referensi `dim_date(date_id)` format `YYYYMMDD` |
| 4 | `aqi_category_id` | `INTEGER` (FK) | `NOT NULL`, referensi `dim_aqi_category(aqi_category_id)` (`1`..`6`) |
| 5 | `observation_time` | `TIMESTAMP` | `NOT NULL`, format ISO valid (`Asia/Jakarta`), bagian kunci unik |
| 6 | `hour_of_day` | `INTEGER` | `NOT NULL`, jam lokal (`0`–`23`) hasil ekstraksi transformasi Polars |
| 7 | `pm2_5` | `DOUBLE` | `NOT NULL`, partikulat halus (`0.0 <= pm2_5 <= 1000.0` $\mu\text{g/m}^3$) |
| 8 | `pm10` | `DOUBLE` | `NOT NULL`, partikulat kasar (`0.0 <= pm10 <= 2000.0` $\mu\text{g/m}^3$) |
| 9 | `carbon_monoxide` | `DOUBLE` | Opsional di API (`0.0 <= co <= 50000.0`), diimputasi median per kota |
| 10 | `nitrogen_dioxide` | `DOUBLE` | Opsional di API (`0.0 <= no2 <= 2000.0`), diimputasi median per kota |
| 11 | `sulphur_dioxide` | `DOUBLE` | Opsional di API (`0.0 <= so2 <= 2000.0`), diimputasi median per kota |
| 12 | `ozone` | `DOUBLE` | Opsional di API (`0.0 <= o3 <= 1000.0`), diimputasi median per kota |
| 13 | `european_aqi` | `DOUBLE` | Opsional di API (`0.0 <= eaqi <= 1000.0`), diimputasi median per kota |
| 14 | `us_aqi` | `DOUBLE` | `NOT NULL`, indeks kualitas udara US EPA (`0.0 <= us_aqi <= 1000.0`) |
| 15 | `temperature_2m` | `DOUBLE` | `NOT NULL`, suhu udara 2 meter (`-10.0 <= temp <= 60.0` °C) |
| 16 | `relative_humidity_2m` | `DOUBLE` | `NOT NULL`, kelembapan relatif (`0.0 <= rh <= 100.0` %) |
| 17 | `precipitation` | `DOUBLE` | `NOT NULL`, curah hujan per jam (`0.0 <= precip <= 500.0` mm) |
| 18 | `wind_speed_10m` | `DOUBLE` | `NOT NULL`, kecepatan angin 10 meter (`0.0 <= wind <= 200.0` km/h) |
| 19 | `pm2_5_lag_1h` | `DOUBLE` | `NOT NULL`, nilai `pm2_5` 1 jam sebelumnya per kota (fitur lag Polars) |
| 20 | `pm2_5_rolling_6h` | `DOUBLE` | `NOT NULL`, rata-rata bergerak 6 jam terakhir per kota |
| 21 | `pm_ratio` | `DOUBLE` | `NOT NULL`, rasio `pm2_5 / (pm10 + 1e-6)` dibatasi rentang `[0.0, 1.5]` |
| 22 | `temp_humidity_index` | `DOUBLE` | `NOT NULL`, indeks ketidaknyamanan termal dari `temperature_2m` & RH |
| 23 | `predicted_pm2_5` | `DOUBLE` | Prediksi `RandomForestRegressor` untuk jam berikutnya ($t+1$h) |
| 24 | `anomaly_score` | `DOUBLE` | Skor keputusan model `IsolationForest(contamination=0.025)` |
| 25 | `is_anomaly` | `BOOLEAN` | Penanda observasi anomali multivariat (`TRUE` jika `label == -1`) |

---

## 3. Skema Tabel Dimensi (Star Schema DuckDB)

### `dim_city` (5 baris)
| Kolom | Tipe | Keterangan |
|---|---|---|
| `city_id` | `VARCHAR` (PK) | Kode unik kota (`JKT`, `SBY`, `BDG`, `SMG`, `MDN`) |
| `city_name` | `VARCHAR` | Nama kota |
| `province` | `VARCHAR` | Provinsi |
| `latitude` | `DOUBLE` | Koordinat lintang titik pengambilan Open-Meteo |
| `longitude` | `DOUBLE` | Koordinat bujur titik pengambilan Open-Meteo |
| `elevation_m` | `DOUBLE` | Ketinggian wilayah (meter) |

### `dim_date` (91 baris)
| Kolom | Tipe | Keterangan |
|---|---|---|
| `date_id` | `INTEGER` (PK) | Kunci tanggal format `YYYYMMDD` |
| `full_date` | `DATE` | Tanggal kalender |
| `year` | `INTEGER` | Tahun observasi |
| `month` | `INTEGER` | Bulan (`9`–`11`) |
| `day` | `INTEGER` | Tanggal dalam bulan (`1`–`31`) |
| `day_of_week` | `INTEGER` | Nomor hari Polars (`1` Senin s.d. `7` Minggu) |
| `is_weekend` | `BOOLEAN` | `TRUE` untuk Sabtu/Minggu (`day_of_week >= 6`) |

### `dim_aqi_category` (6 baris)
| Kolom | Tipe | Keterangan |
|---|---|---|
| `aqi_category_id` | `INTEGER` (PK) | ID kategori (`1`–`6`) |
| `category_name` | `VARCHAR` | `Good`, `Moderate`, `Unhealthy for Sensitive Groups`, `Unhealthy`, `Very Unhealthy`, `Hazardous` |
| `min_aqi` | `INTEGER` | Batas bawah US AQI |
| `max_aqi` | `INTEGER` | Batas atas US AQI |
| `health_advisory` | `VARCHAR` | Rekomendasi kesehatan singkat untuk kategori terkait |

---

## 4. Skema Artefak Karantina (`data/quarantine/quarantined_records.parquet`)

Setiap record yang melanggar aturan kunci komposit `(city_id, observation_time)` atau gagal melewati validasi Pydantic `MergedAirQualityContract` ditolak masuk ke `fact_air_quality_hourly` dan disimpan beserta dua kolom audit tambahan:
- `rejection_reason` (`VARCHAR`): alasan spesifik kegagalan validasi field atau duplikasi kunci.
- `quarantined_at_utc` (`VARCHAR`): timestamp ISO-8601 UTC saat record diisolasi.
