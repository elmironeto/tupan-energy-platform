WITH aneel AS (
    SELECT * FROM {{ ref('stg_aneel_power_plants') }}
),
ons_plants AS (
    SELECT
        plant_natural_key,
        is_synthetic,
        MAX(plant_name) AS plant_name,
        MAX(ons_plant_id) AS ons_plant_id,
        MAX(ceg_code) AS ceg_code,
        MAX(state_uf) AS state_uf,
        MAX(subsystem_id) AS subsystem_id,
        MAX(energy_source_code) AS energy_source_code
    FROM {{ ref('stg_ons_generation') }}
    GROUP BY plant_natural_key, is_synthetic
),
combined AS (
    SELECT
        COALESCE(a.plant_natural_key, o.plant_natural_key) AS plant_natural_key,
        COALESCE(a.is_synthetic, o.is_synthetic) AS is_synthetic,
        COALESCE(a.ceg_code, o.ceg_code) AS ceg_code,
        o.ons_plant_id,
        COALESCE(a.plant_name, o.plant_name) AS plant_name,
        COALESCE(a.state_uf, o.state_uf, 'NA') AS state_uf,
        COALESCE(o.subsystem_id, 'NA') AS subsystem_id,
        COALESCE(a.energy_source_code, o.energy_source_code, 'OUTRAS') AS energy_source_code,
        a.generation_type_code,
        a.plant_phase,
        a.granted_capacity_mw,
        a.inspected_capacity_mw,
        a.physical_guarantee_mw,
        a.latitude,
        a.longitude,
        a.sub_basin,
        a.municipalities,
        CASE
            WHEN a.plant_natural_key IS NOT NULL AND o.plant_natural_key IS NOT NULL
                THEN 'aneel_and_ons'
            WHEN a.plant_natural_key IS NOT NULL THEN 'aneel_only'
            ELSE 'ons_only'
        END AS registry_origin
    FROM aneel AS a
    FULL OUTER JOIN ons_plants AS o
      ON a.plant_natural_key = o.plant_natural_key
     AND a.is_synthetic = o.is_synthetic
)
SELECT
    MD5(CONCAT_WS('|', plant_natural_key, CAST(is_synthetic AS STRING))) AS power_plant_sk,
    MD5(state_uf) AS geography_sk,
    MD5(energy_source_code) AS energy_source_sk,
    plant_natural_key,
    ceg_code,
    ons_plant_id,
    plant_name,
    state_uf,
    subsystem_id,
    energy_source_code,
    generation_type_code,
    plant_phase,
    granted_capacity_mw,
    inspected_capacity_mw,
    physical_guarantee_mw,
    latitude,
    longitude,
    sub_basin,
    municipalities,
    registry_origin,
    is_synthetic
FROM combined
