-- Associação espacial auditável Usina (ANEEL) <-> Estação Meteorológica (INMET).
-- Regra de governança: registra distância Haversine em km e critérios explícitos de
-- representatividade, jamais assumindo equivalência espacial automática.
WITH plants AS (
    SELECT
        plant_natural_key,
        state_uf,
        latitude AS plant_lat,
        longitude AS plant_lon,
        is_synthetic
    FROM {{ ref('stg_aneel_power_plants') }}
    WHERE latitude IS NOT NULL
      AND longitude IS NOT NULL
      AND latitude BETWEEN -34.0 AND 6.0
      AND longitude BETWEEN -74.5 AND -34.0
),
stations AS (
    SELECT
        wmo_code,
        state_uf,
        latitude AS station_lat,
        longitude AS station_lon,
        is_synthetic
    FROM {{ ref('stg_inmet_stations') }}
    WHERE latitude IS NOT NULL
      AND longitude IS NOT NULL
      AND latitude BETWEEN -34.0 AND 6.0
      AND longitude BETWEEN -74.5 AND -34.0
),
pairs AS (
    SELECT
        p.plant_natural_key,
        s.wmo_code,
        p.is_synthetic,
        (p.state_uf = s.state_uf) AS same_state_flag,
        {{ tupan_haversine_km('p.plant_lat', 'p.plant_lon', 's.station_lat', 's.station_lon') }}
            AS distance_km
    FROM plants AS p
    JOIN stations AS s
      ON p.is_synthetic = s.is_synthetic
     AND ABS(p.plant_lat - s.station_lat) <= 1.5
     AND ABS(p.plant_lon - s.station_lon) <= 1.5
),
ranked AS (
    SELECT
        plant_natural_key,
        wmo_code,
        is_synthetic,
        same_state_flag,
        ROUND(distance_km, 3) AS distance_km,
        ROW_NUMBER() OVER (
            PARTITION BY plant_natural_key, is_synthetic
            ORDER BY distance_km ASC, wmo_code ASC
        ) AS station_rank,
        CASE
            WHEN distance_km <= 25.0 THEN 'high'
            WHEN distance_km <= {{ var('max_station_distance_km', 50.0) }} THEN 'medium'
            WHEN distance_km <= 100.0 THEN 'low'
            ELSE 'unrepresentative'
        END AS representativeness_tier,
        (distance_km <= {{ var('max_station_distance_km', 50.0) }}) AS within_max_distance_flag,
        'haversine_wgs84_bbox_1.5deg' AS association_method
    FROM pairs
)
SELECT *
FROM ranked
WHERE station_rank <= 3
