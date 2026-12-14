WITH normalized AS (
    SELECT
        snapshot_date,
        plant_name,
        ceg_code,
        {{ tupan_ceg_base('ceg_code') }} AS ceg_base_code,
        COALESCE(
            {{ tupan_ceg_base('ceg_code') }},
            plant_natural_key
        ) AS plant_natural_key,
        {{ tupan_normalize_uf('state_uf') }} AS state_uf,
        generation_type_code,
        {{ tupan_energy_source_code('generation_type_code', 'fuel_origin') }} AS energy_source_code,
        plant_phase,
        fuel_origin,
        fuel_source,
        operation_start_date,
        granted_capacity_mw,
        inspected_capacity_mw,
        physical_guarantee_mw,
        latitude,
        longitude,
        sub_basin,
        municipalities,
        is_synthetic,
        bronze_source_uri
    FROM {{ tupan_silver_source('aneel_siga') }}
    WHERE plant_natural_key IS NOT NULL
),
ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY plant_natural_key, is_synthetic
            ORDER BY
                CASE WHEN latitude IS NOT NULL AND longitude IS NOT NULL THEN 0 ELSE 1 END ASC,
                snapshot_date DESC NULLS LAST,
                inspected_capacity_mw DESC NULLS LAST,
                granted_capacity_mw DESC NULLS LAST,
                ceg_code DESC NULLS LAST,
                bronze_source_uri DESC
        ) AS rn
    FROM normalized
)
SELECT
    plant_natural_key,
    snapshot_date,
    plant_name,
    ceg_code,
    ceg_base_code,
    state_uf,
    generation_type_code,
    energy_source_code,
    plant_phase,
    fuel_origin,
    fuel_source,
    operation_start_date,
    granted_capacity_mw,
    inspected_capacity_mw,
    physical_guarantee_mw,
    latitude,
    longitude,
    sub_basin,
    municipalities,
    is_synthetic,
    bronze_source_uri
FROM ranked
WHERE rn = 1
