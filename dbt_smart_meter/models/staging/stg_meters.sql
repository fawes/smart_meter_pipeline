SELECT
    CAST(ingest_date AS DATE) AS ingest_date,
    meter_id,
    customer_id,
    region
FROM {{ source('bronze', 'bronze_meters') }}
