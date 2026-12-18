WITH known_meters AS (
    SELECT
        meter_id,
        customer_id,
        region,
        FALSE       AS is_inferred,
        ingest_date AS updated_date
    FROM {{ ref('stg_meters') }}
    WHERE ingest_date <= CAST('{{ var("run_date", "2026-04-02") }}' AS DATE)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY meter_id ORDER BY ingest_date DESC) = 1
),
inferred_meters AS (
    SELECT DISTINCT
        s.meter_id,
        'UNKNOWN'                                          AS customer_id,
        'UNKNOWN'                                          AS region,
        TRUE                                               AS is_inferred,
        CAST('{{ var("run_date", "2026-04-02") }}' AS DATE) AS updated_date
    FROM {{ ref('silver_meter_readings') }} AS s
    LEFT JOIN known_meters AS k
           ON s.meter_id = k.meter_id
    WHERE s.ingest_date <= CAST('{{ var("run_date", "2026-04-02") }}' AS DATE)
      AND k.meter_id IS NULL
),
combined AS (
    SELECT * FROM known_meters
    UNION ALL
    SELECT * FROM inferred_meters
)
SELECT
    md5(meter_id) AS meter_sk,
    meter_id,
    customer_id,
    region,
    is_inferred,
    updated_date
FROM combined
