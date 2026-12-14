-- Granularidade: 1 linha por estação INMET x hora UTC x flag is_synthetic.
SELECT
    MD5(
        CONCAT_WS(
            '|',
            wmo_code,
            CAST({{ tupan_time_sk('hour_ts_utc') }} AS STRING),
            CAST(is_synthetic AS STRING)
        )
    ) AS weather_observation_sk,
    {{ tupan_time_sk('hour_ts_utc') }} AS time_sk,
    MD5(CONCAT_WS('|', wmo_code, CAST(is_synthetic AS STRING))) AS weather_station_sk,
    MD5(MAX(state_uf)) AS geography_sk,
    hour_ts_utc,
    SUM(precipitation_mm) AS precipitation_mm,
    AVG(pressure_station_hpa) AS pressure_station_hpa,
    AVG(solar_radiation_kj_m2) AS solar_radiation_kj_m2,
    AVG(temperature_c) AS temperature_c,
    AVG(relative_humidity_pct) AS relative_humidity_pct,
    AVG(wind_speed_ms) AS wind_speed_ms,
    is_synthetic,
    MAX(bronze_source_uri) AS bronze_source_uri
FROM {{ ref('stg_inmet_observations') }}
GROUP BY
    wmo_code,
    hour_ts_utc,
    is_synthetic
