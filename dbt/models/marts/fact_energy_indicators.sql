-- Granularidade: 1 linha por subsistema x UF x fonte x data UTC x flag is_synthetic.
WITH gen_daily AS (
    SELECT
        CAST(hour_ts_utc AS DATE) AS date_utc,
        subsystem_id,
        state_uf,
        energy_source_code,
        is_synthetic,
        SUM(generation_mw) AS total_generation_mwh,
        AVG(generation_mw) AS avg_generation_mw,
        COUNT(DISTINCT plant_natural_key) AS active_plants_count
    FROM {{ ref('stg_ons_generation') }}
    GROUP BY CAST(hour_ts_utc AS DATE), subsystem_id, state_uf, energy_source_code, is_synthetic
),
fc_daily AS (
    SELECT
        CAST(hour_ts_utc AS DATE) AS date_utc,
        subsystem_id,
        state_uf,
        energy_source_code,
        is_synthetic,
        SUM(programmed_generation_mw) AS total_programmed_mwh,
        SUM(verified_generation_mw) AS total_verified_mwh,
        AVG(installed_capacity_mw) AS avg_installed_capacity_mw,
        AVG(capacity_factor) AS avg_capacity_factor
    FROM {{ ref('stg_ons_capacity_factor') }}
    GROUP BY CAST(hour_ts_utc AS DATE), subsystem_id, state_uf, energy_source_code, is_synthetic
),
merged AS (
    SELECT
        COALESCE(g.date_utc, f.date_utc) AS date_utc,
        COALESCE(g.subsystem_id, f.subsystem_id, 'NA') AS subsystem_id,
        COALESCE(g.state_uf, f.state_uf, 'NA') AS state_uf,
        COALESCE(g.energy_source_code, f.energy_source_code, 'OUTRAS') AS energy_source_code,
        COALESCE(g.is_synthetic, f.is_synthetic) AS is_synthetic,
        g.total_generation_mwh,
        g.avg_generation_mw,
        COALESCE(g.active_plants_count, 0) AS active_plants_count,
        f.total_programmed_mwh,
        f.total_verified_mwh,
        f.avg_installed_capacity_mw,
        f.avg_capacity_factor
    FROM gen_daily AS g
    FULL OUTER JOIN fc_daily AS f
      ON g.date_utc = f.date_utc
     AND g.subsystem_id = f.subsystem_id
     AND g.state_uf = f.state_uf
     AND g.energy_source_code = f.energy_source_code
     AND g.is_synthetic = f.is_synthetic
)
SELECT
    MD5(
        CONCAT_WS(
            '|',
            CAST(date_utc AS STRING),
            subsystem_id,
            state_uf,
            energy_source_code,
            CAST(is_synthetic AS STRING)
        )
    ) AS energy_indicator_sk,
    MD5(state_uf) AS geography_sk,
    MD5(energy_source_code) AS energy_source_sk,
    date_utc,
    subsystem_id,
    state_uf,
    energy_source_code,
    total_generation_mwh,
    avg_generation_mw,
    active_plants_count,
    total_programmed_mwh,
    total_verified_mwh,
    avg_installed_capacity_mw,
    avg_capacity_factor,
    is_synthetic
FROM merged
