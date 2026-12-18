SELECT
    reading_id,
    ingest_date,
    meter_id,
    reading_ts,
    reading_date,
    cumulative_register_kwh,
    prev_register_kwh,
    kwh_consumed,
    quality_flag,
    ingested_at
FROM {{ ref('int_readings_with_delta') }}
WHERE quality_flag IN ('VALID', 'FIRST_READING')
