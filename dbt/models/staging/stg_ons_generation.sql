SELECT
    event_ts_utc,
    date_trunc('hour', event_ts_utc) AS hour_ts_utc,
    source_timestamp_raw,
    source_timezone,
    COALESCE(NULLIF(subsystem_id, ''), 'NA') AS subsystem_id,
    subsystem_name,
    {{ tupan_normalize_uf('state_uf') }} AS state_uf,
    state_name,
    operation_modality,
    plant_type_raw,
    fuel_type_raw,
    {{ tupan_energy_source_code('plant_type_raw', 'fuel_type_raw') }} AS energy_source_code,
    plant_name,
    ons_plant_id,
    ceg_code,
    {{ tupan_ceg_base('ceg_code') }} AS ceg_base_code,
    COALESCE(
        {{ tupan_ceg_base('ceg_code') }},
        CASE WHEN ons_plant_id IS NOT NULL THEN CONCAT('ONS:', UPPER(ons_plant_id)) END,
        CASE WHEN plant_name IS NOT NULL THEN CONCAT('ONS_NAME:', UPPER(plant_name)) END,
        'ONS_UNKNOWN'
    ) AS plant_natural_key,
    generation_mw,
    is_synthetic,
    bronze_source_uri
FROM {{ tupan_silver_source('ons_geracao_usina') }}
WHERE event_ts_utc IS NOT NULL
