WITH ranked AS (
    SELECT
        wmo_code,
        region_code,
        {{ tupan_normalize_uf('state_uf') }} AS state_uf,
        station_name,
        latitude,
        longitude,
        altitude_m,
        foundation_date_raw,
        is_synthetic,
        bronze_source_uri,
        ROW_NUMBER() OVER (
            PARTITION BY wmo_code, is_synthetic
            ORDER BY bronze_source_uri DESC, latitude DESC NULLS LAST
        ) AS rn
    FROM {{ tupan_silver_source('inmet_stations') }}
    WHERE wmo_code IS NOT NULL
)
SELECT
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
FROM ranked
WHERE rn = 1
