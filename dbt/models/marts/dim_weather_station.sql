SELECT
    MD5(CONCAT_WS('|', wmo_code, CAST(is_synthetic AS STRING))) AS weather_station_sk,
    MD5(state_uf) AS geography_sk,
    wmo_code,
    region_code,
    state_uf,
    station_name,
    latitude,
    longitude,
    altitude_m,
    foundation_date_raw,
    is_synthetic,
    bronze_source_uri
FROM {{ ref('stg_inmet_stations') }}
