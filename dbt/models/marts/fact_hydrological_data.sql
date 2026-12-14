-- Contrato dimensional Gold para dados hidrológicos (ANA).
-- Permanece vazio (0 linhas) até ativação do conector ANA em fase posterior.
SELECT
    CAST(NULL AS STRING) AS hydrological_data_sk,
    CAST(NULL AS BIGINT) AS time_sk,
    CAST(NULL AS STRING) AS geography_sk,
    station_code,
    river_basin,
    state_uf,
    measurement_ts_utc,
    streamflow_m3_s,
    water_level_cm,
    rainfall_mm,
    is_synthetic,
    bronze_source_uri
FROM {{ ref('stg_ana_hydrological') }}
