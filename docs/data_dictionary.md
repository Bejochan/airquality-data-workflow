# Data Dictionary & Kontrak Data

## Sumber Data Publik
- **Air Quality API:** `https://air-quality-api.open-meteo.com/v1/air-quality` (ECMWF / CAMS)
- **Weather Archive API:** `https://archive-api.open-meteo.com/v1/archive` (ERA5 Reanalysis)
- **Lisensi:** CC BY 4.0 (Open-Meteo)

## Skema Tabel Fakta (`fact_air_quality_hourly`)

| Kolom | Tipe | Aturan Validasi / Makna |
|---|---|---|
| `fact_id` | VARCHAR (PK) | SHA-1 deterministik dari `(city_id, observation_time)` |
| `city_id` | VARCHAR (FK) | `JKT`, `SBY`, `BDG`, `SMG`, `MDN` |
| `date_id` | INTEGER (FK) | Kunci tanggal `YYYYMMDD` |
| `aqi_category_id` | INTEGER (FK) | Kategori US EPA (`1` Good s.d. `6` Hazardous) |
| `observation_time` | TIMESTAMP | Waktu pengamatan per jam (`Asia/Jakarta`) |
| `pm2_5` | DOUBLE | Partikulat halus (`0.0 <= pm2_5 <= 1000.0` ug/m3) |
| `pm10` | DOUBLE | Partikulat kasar (`0.0 <= pm10 <= 2000.0` ug/m3) |
| `us_aqi` | DOUBLE | Indeks kualitas udara US (`0.0 <= us_aqi <= 1000.0`) |
| `temperature_2m` | DOUBLE | Suhu udara 2 meter (`-10.0 <= temp <= 60.0` °C) |
| `relative_humidity_2m` | DOUBLE | Kelembapan relatif (`0.0 <= rh <= 100.0` %) |
| `precipitation` | DOUBLE | Curah hujan per jam (`>= 0.0` mm) |
| `wind_speed_10m` | DOUBLE | Kecepatan angin 10 meter (`>= 0.0` km/h) |
| `pm2_5_lag_1h` | DOUBLE | Nilai `pm2_5` 1 jam sebelumnya per kota |
| `pm2_5_rolling_6h` | DOUBLE | Rata-rata bergerak 6 jam terakhir per kota |
| `predicted_pm2_5` | DOUBLE | Prediksi model Random Forest untuk $t+1$ jam |
| `anomaly_score` | DOUBLE | Skor keputusan `IsolationForest` |
| `is_anomaly` | BOOLEAN | Penanda anomali polusi multivariat |

