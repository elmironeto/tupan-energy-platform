-- Granularidade: 1 linha por usina x hora UTC x flag is_synthetic.
SELECT
    MD5(
        CONCAT_WS(
            '|',
            plant_natural_key,
            CAST({{ tupan_time_sk('hour_ts_utc') }} AS STRING),
            CAST(is_synthetic AS STRING)
        )
    ) AS energy_generation_sk,
    {{ tupan_time_sk('hour_ts_utc') }} AS time_sk,
    MD5(CONCAT_WS('|', plant_natural_key, CAST(is_synthetic AS STRING))) AS power_plant_sk,
    MD5(MAX(state_uf)) AS geography_sk,
    MD5(MAX(energy_source_code)) AS energy_source_sk,
    hour_ts_utc,
    MAX(subsystem_id) AS subsystem_id,
    AVG(generation_mw) AS generation_mw,
    COUNT(*) AS source_records_aggregated,
    'utc_hourly_mean' AS aggregation_strategy,
    is_synthetic,
    MAX(bronze_source_uri) AS bronze_source_uri
FROM {{ ref('stg_ons_generation') }}
GROUP BY
    plant_natural_key,
    hour_ts_utc,
    is_synthetic
