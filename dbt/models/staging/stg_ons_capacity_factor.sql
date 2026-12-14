SELECT
    event_ts_utc,
    date_trunc('hour', event_ts_utc) AS hour_ts_utc,
    source_timestamp_raw,
    source_timezone,
    COALESCE(NULLIF(subsystem_id, ''), 'NA') AS subsystem_id,
    subsystem_name,
    {{ tupan_normalize_uf('state_uf') }} AS state_uf,
    state_name,
    plant_type_raw,
    {{ tupan_energy_source_code('plant_type_raw', 'plant_type_raw') }} AS energy_source_code,
    plant_or_cluster_name,
    ons_plant_id,
    ceg_code,
    programmed_generation_mw,
    verified_generation_mw,
    installed_capacity_mw,
    capacity_factor,
    is_synthetic,
    bronze_source_uri
FROM {{ tupan_silver_source('ons_fator_capacidade') }}
WHERE event_ts_utc IS NOT NULL
