WITH distinct_hours AS (
    SELECT DISTINCT hour_ts_utc FROM {{ ref('stg_ons_generation') }}
    UNION
    SELECT DISTINCT hour_ts_utc FROM {{ ref('stg_ons_capacity_factor') }}
    UNION
    SELECT DISTINCT hour_ts_utc FROM {{ ref('stg_inmet_observations') }}
),
enriched AS (
    SELECT
        {{ tupan_time_sk('hour_ts_utc') }} AS time_sk,
        hour_ts_utc,
        {{ tupan_to_brt('hour_ts_utc') }} AS hour_ts_brt,
        CAST(hour_ts_utc AS DATE) AS date_utc,
        CAST(EXTRACT(YEAR FROM hour_ts_utc) AS INT) AS year_utc,
        CAST(EXTRACT(MONTH FROM hour_ts_utc) AS INT) AS month_utc,
        CAST(EXTRACT(DAY FROM hour_ts_utc) AS INT) AS day_utc,
        CAST(EXTRACT(HOUR FROM hour_ts_utc) AS INT) AS hour_utc,
        {{ tupan_day_of_week_iso('hour_ts_utc') }} AS iso_day_of_week_utc,
        ({{ tupan_day_of_week_iso('hour_ts_utc') }} IN (6, 7)) AS is_weekend_utc,
        {{ tupan_year_month('hour_ts_utc') }} AS year_month_utc
    FROM distinct_hours
    WHERE hour_ts_utc IS NOT NULL
)
SELECT
    *,
    CASE
        WHEN EXTRACT(HOUR FROM hour_ts_brt) BETWEEN 18 AND 20
         AND NOT is_weekend_utc THEN TRUE
        ELSE FALSE
    END AS is_brazil_peak_hour
FROM enriched
