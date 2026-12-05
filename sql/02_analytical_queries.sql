-- Query Analitik Lintas Dimensi Star Schema Kualitas Udara & Meteorologi

-- Q1: Ringkasan kualitas udara per kota dan proporsi jam tidak sehat (US AQI > 100)
SELECT
    c.city_id,
    c.city_name,
    COUNT(*) AS total_hours,
    ROUND(AVG(f.pm2_5), 2) AS avg_pm2_5,
    ROUND(MAX(f.pm2_5), 2) AS max_pm2_5,
    ROUND(AVG(f.us_aqi), 2) AS avg_us_aqi,
    SUM(CASE WHEN f.us_aqi > 100 THEN 1 ELSE 0 END) AS unhealthy_hours,
    ROUND(100.0 * SUM(CASE WHEN f.us_aqi > 100 THEN 1 ELSE 0 END) / COUNT(*), 2) AS unhealthy_pct
FROM fact_air_quality_hourly f
JOIN dim_city c ON f.city_id = c.city_id
GROUP BY c.city_id, c.city_name
ORDER BY avg_pm2_5 DESC;

-- Q2: Distribusi kategori US AQI keseluruhan
SELECT
    a.aqi_category_id,
    a.category_name,
    COUNT(*) AS observation_hours,
    ROUND(AVG(f.pm2_5), 2) AS mean_pm2_5
FROM fact_air_quality_hourly f
JOIN dim_aqi_category a ON f.aqi_category_id = a.aqi_category_id
GROUP BY a.aqi_category_id, a.category_name
ORDER BY a.aqi_category_id;

-- Q3: Pengaruh hujan (precipitation > 0) & hari kerja vs akhir pekan terhadap PM2.5
SELECT
    CASE WHEN f.precipitation > 0.1 THEN 'Hujan' ELSE 'Kering' END AS rain_condition,
    CASE WHEN d.is_weekend THEN 'Akhir Pekan' ELSE 'Hari Kerja' END AS day_type,
    COUNT(*) AS hours_count,
    ROUND(AVG(f.pm2_5), 2) AS avg_pm2_5,
    ROUND(AVG(f.wind_speed_10m), 2) AS avg_wind_kmh
FROM fact_air_quality_hourly f
JOIN dim_date d ON f.date_id = d.date_id
GROUP BY 1, 2
ORDER BY avg_pm2_5 DESC;

