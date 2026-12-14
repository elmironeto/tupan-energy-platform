SELECT
    wmo_code,
    {{ tupan_normalize_uf('state_uf') }} AS state_uf,
    observation_ts_utc,
    date_trunc('hour', observation_ts_utc) AS hour_ts_utc,
    source_timestamp_raw,
    source_timezone,
    precipitation_mm,
    pressure_station_hpa,
    solar_radiation_kj_m2,
    temperature_c,
    relative_humidity_pct,
    wind_speed_ms,
    is_synthetic,
    bronze_source_uri
FROM {{ tupan_silver_source('inmet_observations') }}
WHERE wmo_code IS NOT NULL
  AND observation_ts_utc IS NOT NULL
