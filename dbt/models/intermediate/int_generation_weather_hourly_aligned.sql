-- Alinhamento temporal explícito na granularidade horária UTC antes do pareamento
-- entre geração elétrica (ONS) e observações meteorológicas (INMET).
WITH gen_hourly AS (
    SELECT
        plant_natural_key,
        energy_source_code,
        hour_ts_utc,
        is_synthetic,
        AVG(generation_mw) AS avg_generation_mw,
        SUM(generation_mw) AS total_generation_mwh
    FROM {{ ref('stg_ons_generation') }}
    GROUP BY plant_natural_key, energy_source_code, hour_ts_utc, is_synthetic
),
weather_hourly AS (
    SELECT
        wmo_code,
        hour_ts_utc,
        is_synthetic,
        SUM(precipitation_mm) AS precipitation_mm,
        AVG(temperature_c) AS temperature_c,
        AVG(relative_humidity_pct) AS relative_humidity_pct,
        AVG(wind_speed_ms) AS wind_speed_ms,
        AVG(solar_radiation_kj_m2) AS solar_radiation_kj_m2
    FROM {{ ref('stg_inmet_observations') }}
    GROUP BY wmo_code, hour_ts_utc, is_synthetic
),
best_station AS (
    SELECT
        plant_natural_key,
        wmo_code,
        is_synthetic,
        distance_km,
        representativeness_tier,
        within_max_distance_flag,
        association_method
    FROM {{ ref('int_power_plant_weather_station_map') }}
    WHERE station_rank = 1
      AND within_max_distance_flag = TRUE
)
SELECT
    g.plant_natural_key,
    b.wmo_code,
    g.energy_source_code,
    g.hour_ts_utc,
    {{ tupan_year_month('g.hour_ts_utc') }} AS year_month_utc,
    g.is_synthetic,
    g.avg_generation_mw,
    g.total_generation_mwh,
    w.precipitation_mm,
    w.temperature_c,
    w.relative_humidity_pct,
    w.wind_speed_ms,
    w.solar_radiation_kj_m2,
    b.distance_km,
    b.representativeness_tier,
    b.association_method,
    'utc_hourly_exact_truncation' AS temporal_alignment_strategy
FROM gen_hourly AS g
JOIN best_station AS b
  ON g.plant_natural_key = b.plant_natural_key
 AND g.is_synthetic = b.is_synthetic
JOIN weather_hourly AS w
  ON b.wmo_code = w.wmo_code
 AND g.hour_ts_utc = w.hour_ts_utc
 AND g.is_synthetic = w.is_synthetic
