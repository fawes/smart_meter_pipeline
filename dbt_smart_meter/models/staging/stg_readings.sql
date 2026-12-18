WITH ranked AS (
    SELECT
        CAST(ingest_date AS DATE) AS ingest_date,
        meter_id,
        reading_ts,
        CAST(reading_ts AS DATE)  AS reading_date,
        cumulative_register_kwh,
        ingested_at,
        ROW_NUMBER() OVER (
            PARTITION BY meter_id, reading_ts
            ORDER BY ingested_at DESC
        ) AS rn
    FROM {{ source('bronze', 'bronze_readings') }}
)
SELECT
    meter_id || '_' || strftime(reading_ts, '%Y%m%d%H%M%S') AS reading_id,
    ingest_date,
    meter_id,
    reading_ts,
    reading_date,
    cumulative_register_kwh,
    ingested_at
FROM ranked
WHERE rn = 1
