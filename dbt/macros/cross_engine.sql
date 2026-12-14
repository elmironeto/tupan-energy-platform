{% macro tupan_silver_source(dataset_name) -%}
  {%- if target.type == 'duckdb' -%}
    {%- set bucket = env_var('MINIO_BUCKET_SILVER', 'tupan-silver') -%}
    {%- set mode = var('tupan_data_mode', 'real') -%}
    read_parquet('s3://{{ bucket }}/{{ mode }}/dataset={{ dataset_name }}/partition=*/data.parquet', hive_partitioning=true)
  {%- elif target.type == 'databricks' -%}
    `{{ env_var('DATABRICKS_CATALOG', 'tupan') }}`.`{{ env_var('DATABRICKS_SCHEMA_SILVER', 'silver') }}`.`{{ dataset_name }}`
  {%- else -%}
    {{ exceptions.raise_compiler_error("Target não suportado no TUPAN: " ~ target.type) }}
  {%- endif -%}
{%- endmacro %}

{% macro tupan_to_brt(ts_utc_expr) -%}
  {%- if target.type == 'duckdb' -%}
    timezone('America/Sao_Paulo', CAST({{ ts_utc_expr }} AS TIMESTAMPTZ))
  {%- else -%}
    from_utc_timestamp({{ ts_utc_expr }}, 'America/Sao_Paulo')
  {%- endif -%}
{%- endmacro %}

{% macro tupan_time_sk(ts_utc_expr) -%}
  {%- if target.type == 'duckdb' -%}
    CAST(strftime(CAST({{ ts_utc_expr }} AS TIMESTAMP), '%Y%m%d%H') AS BIGINT)
  {%- else -%}
    CAST(date_format({{ ts_utc_expr }}, 'yyyyMMddHH') AS BIGINT)
  {%- endif -%}
{%- endmacro %}

{% macro tupan_year_month(ts_utc_expr) -%}
  {%- if target.type == 'duckdb' -%}
    strftime(CAST({{ ts_utc_expr }} AS TIMESTAMP), '%Y-%m')
  {%- else -%}
    date_format({{ ts_utc_expr }}, 'yyyy-MM')
  {%- endif -%}
{%- endmacro %}

{% macro tupan_day_of_week_iso(ts_utc_expr) -%}
  {%- if target.type == 'duckdb' -%}
    CAST(EXTRACT(ISODOW FROM {{ ts_utc_expr }}) AS INT)
  {%- else -%}
    ((dayofweek({{ ts_utc_expr }}) + 5) % 7) + 1
  {%- endif -%}
{%- endmacro %}

{% macro tupan_haversine_km(lat1, lon1, lat2, lon2) -%}
  (
    2.0 * 6371.0088 * ASIN(
      SQRT(
        LEAST(
          1.0,
          POWER(SIN(RADIANS(({{ lat2 }} - {{ lat1 }}) / 2.0)), 2)
          + COS(RADIANS({{ lat1 }})) * COS(RADIANS({{ lat2 }}))
          * POWER(SIN(RADIANS(({{ lon2 }} - {{ lon1 }}) / 2.0)), 2)
        )
      )
    )
  )
{%- endmacro %}

{% macro tupan_normalize_uf(uf_expr) -%}
  CASE
    WHEN UPPER(TRIM(COALESCE({{ uf_expr }}, ''))) IN (
      'AC','AL','AM','AP','BA','CE','DF','ES','GO','MA','MG','MS','MT',
      'PA','PB','PE','PI','PR','RJ','RN','RO','RR','RS','SC','SE','SP','TO'
    ) THEN UPPER(TRIM({{ uf_expr }}))
    WHEN UPPER(TRIM(COALESCE({{ uf_expr }}, ''))) IN ('EX','PY','UY','AR','BO','VE')
      THEN 'EX'
    ELSE 'NA'
  END
{%- endmacro %}

{% macro tupan_energy_source_code(raw_type_expr, raw_fuel_expr) -%}
  CASE
    WHEN UPPER(COALESCE({{ raw_type_expr }}, '') || ' ' || COALESCE({{ raw_fuel_expr }}, ''))
      LIKE '%HIDR%' OR UPPER(COALESCE({{ raw_type_expr }}, '')) IN ('UHE', 'PCH', 'CGH')
      THEN 'HIDRAULICA'
    WHEN UPPER(COALESCE({{ raw_type_expr }}, '') || ' ' || COALESCE({{ raw_fuel_expr }}, ''))
      LIKE '%EOL%' OR UPPER(COALESCE({{ raw_type_expr }}, '')) = 'EOL'
      THEN 'EOLICA'
    WHEN UPPER(COALESCE({{ raw_type_expr }}, '') || ' ' || COALESCE({{ raw_fuel_expr }}, ''))
      LIKE '%SOL%' OR UPPER(COALESCE({{ raw_type_expr }}, '') || ' ' || COALESCE({{ raw_fuel_expr }}, ''))
      LIKE '%FOTO%' OR UPPER(COALESCE({{ raw_type_expr }}, '')) = 'UFV'
      THEN 'SOLAR'
    WHEN UPPER(COALESCE({{ raw_type_expr }}, '') || ' ' || COALESCE({{ raw_fuel_expr }}, ''))
      LIKE '%NUCLE%' OR UPPER(COALESCE({{ raw_type_expr }}, '')) = 'UTN'
      THEN 'NUCLEAR'
    WHEN UPPER(COALESCE({{ raw_type_expr }}, '') || ' ' || COALESCE({{ raw_fuel_expr }}, ''))
      LIKE '%BIOMASS%'
      THEN 'BIOMASSA'
    WHEN UPPER(COALESCE({{ raw_type_expr }}, '') || ' ' || COALESCE({{ raw_fuel_expr }}, ''))
      LIKE '%TERM%' OR UPPER(COALESCE({{ raw_type_expr }}, '')) = 'UTE'
      THEN 'TERMICA'
    ELSE 'OUTRAS'
  END
{%- endmacro %}

{% macro tupan_ceg_base(ceg_expr) -%}
  CASE
    WHEN NULLIF(
      SPLIT_PART(
        REPLACE(UPPER(TRIM(COALESCE(CAST({{ ceg_expr }} AS STRING), ''))), ' ', ''),
        '-',
        1
      ),
      ''
    ) IN ('NA', 'N/A', 'NONE', 'NULL', 'SEMCEG', '-') THEN NULL
    ELSE NULLIF(
      SPLIT_PART(
        REPLACE(UPPER(TRIM(COALESCE(CAST({{ ceg_expr }} AS STRING), ''))), ' ', ''),
        '-',
        1
      ),
      ''
    )
  END
{%- endmacro %}
