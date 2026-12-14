-- Granularidade: usina x estação INMET representativa x fonte x mês UTC x is_synthetic.
-- Governança analítica: reporta correlação estatística de Pearson somente para pares
-- dentro do raio máximo de representatividade; NÃO estabelece causalidade.
SELECT
    MD5(
        CONCAT_WS(
            '|',
            plant_natural_key,
            wmo_code,
            energy_source_code,
            year_month_utc,
            CAST(is_synthetic AS STRING)
        )
    ) AS correlation_sk,
    MD5(CONCAT_WS('|', plant_natural_key, CAST(is_synthetic AS STRING))) AS power_plant_sk,
    MD5(CONCAT_WS('|', wmo_code, CAST(is_synthetic AS STRING))) AS weather_station_sk,
    MD5(energy_source_code) AS energy_source_sk,
    year_month_utc,
    COUNT(*) AS sample_hours,
    AVG(avg_generation_mw) AS mean_generation_mw,
    AVG(wind_speed_ms) AS mean_wind_speed_ms,
    AVG(solar_radiation_kj_m2) AS mean_solar_radiation_kj_m2,
    AVG(temperature_c) AS mean_temperature_c,
    SUM(precipitation_mm) AS total_precipitation_mm,
    CORR(avg_generation_mw, wind_speed_ms) AS pearson_corr_gen_wind,
    CORR(avg_generation_mw, solar_radiation_kj_m2) AS pearson_corr_gen_radiation,
    CORR(avg_generation_mw, temperature_c) AS pearson_corr_gen_temperature,
    CORR(avg_generation_mw, precipitation_mm) AS pearson_corr_gen_precipitation,
    MIN(distance_km) AS distance_km,
    MIN(representativeness_tier) AS representativeness_tier,
    MIN(association_method) AS association_method,
    MIN(temporal_alignment_strategy) AS temporal_alignment_strategy,
    FALSE AS is_causal_inference,
    'CORRELATION_ONLY_NOT_CAUSALITY' AS statistical_interpretation_note,
    is_synthetic
FROM {{ ref('int_generation_weather_hourly_aligned') }}
GROUP BY
    plant_natural_key,
    wmo_code,
    energy_source_code,
    year_month_utc,
    is_synthetic
HAVING COUNT(*) >= {{ var('min_correlation_hours', 2) }}
