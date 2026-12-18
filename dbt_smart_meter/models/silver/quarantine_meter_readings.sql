SELECT
    reading_id,
    ingest_date,
    meter_id,
    reading_ts,
    cumulative_register_kwh,
    prev_register_kwh,
    kwh_consumed,
    'Negative odometer delta detected' AS quarantine_reason,
    ingested_at
FROM {{ ref('int_readings_with_delta') }}
WHERE quality_flag = 'NEGATIVE_JUMP'
