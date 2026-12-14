-- Contrato tipado para dados hidrológicos da ANA (sem dados sintéticos fabricados
-- até a ativação do conector ANA em fase posterior).
SELECT
    CAST(NULL AS STRING) AS station_code,
    CAST(NULL AS STRING) AS river_basin,
    CAST(NULL AS STRING) AS state_uf,
    CAST(NULL AS TIMESTAMP) AS measurement_ts_utc,
    CAST(NULL AS DOUBLE) AS streamflow_m3_s,
    CAST(NULL AS DOUBLE) AS water_level_cm,
    CAST(NULL AS DOUBLE) AS rainfall_mm,
    CAST(FALSE AS BOOLEAN) AS is_synthetic,
    CAST('pending_ana_connector' AS STRING) AS bronze_source_uri
WHERE 1 = 0
