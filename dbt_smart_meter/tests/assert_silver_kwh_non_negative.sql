SELECT
    reading_id,
    meter_id,
    reading_ts,
    kwh_consumed
FROM {{ ref('silver_meter_readings') }}
WHERE kwh_consumed < 0
