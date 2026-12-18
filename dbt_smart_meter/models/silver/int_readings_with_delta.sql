{{ config(materialized='view') }}

WITH with_prev AS (
    SELECT
        reading_id,
        ingest_date,
        meter_id,
        reading_ts,
        reading_date,
        cumulative_register_kwh,
        LAG(cumulative_register_kwh) OVER (
            PARTITION BY meter_id
            ORDER BY reading_ts ASC
        ) AS prev_register_kwh,
        ingested_at
    FROM {{ ref('stg_readings') }}
)
SELECT
    reading_id,
    ingest_date,
    meter_id,
    reading_ts,
    reading_date,
    cumulative_register_kwh,
    prev_register_kwh,
    COALESCE(cumulative_register_kwh - prev_register_kwh, 0.0) AS kwh_consumed,
    CASE
        WHEN prev_register_kwh IS NULL THEN 'FIRST_READING'
        WHEN cumulative_register_kwh - prev_register_kwh < 0 THEN 'NEGATIVE_JUMP'
        ELSE 'VALID'
    END AS quality_flag,
    ingested_at
FROM with_prev
