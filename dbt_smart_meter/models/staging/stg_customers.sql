SELECT
    CAST(ingest_date AS DATE) AS ingest_date,
    customer_id,
    full_name,
    tariff_plan,
    postcode
FROM {{ source('bronze', 'bronze_customers') }}
