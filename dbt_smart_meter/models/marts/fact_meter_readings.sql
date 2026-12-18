SELECT
    s.reading_id,
    m.meter_sk,
    COALESCE(c.customer_sk, '-1') AS customer_sk,
    d.date_sk,
    s.reading_ts,
    s.reading_date,
    s.kwh_consumed
FROM {{ ref('silver_meter_readings') }} AS s
INNER JOIN {{ ref('dim_meter') }} AS m
        ON s.meter_id = m.meter_id
LEFT JOIN {{ ref('dim_customer') }} AS c
       ON m.customer_id = c.customer_id
      AND c.customer_sk <> '-1'
      AND s.reading_ts >= c.valid_from
      AND (s.reading_ts < c.valid_to OR c.valid_to IS NULL)
INNER JOIN {{ ref('dim_date') }} AS d
        ON s.reading_date = d.full_date
WHERE s.ingest_date <= CAST('{{ var("run_date", "2026-04-02") }}' AS DATE)
