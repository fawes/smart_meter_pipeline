WITH change_history AS (
    SELECT
        customer_id,
        full_name,
        tariff_plan,
        postcode,
        ingest_date,
        LAG(tariff_plan) OVER (PARTITION BY customer_id ORDER BY ingest_date) AS prev_tariff,
        LAG(postcode)    OVER (PARTITION BY customer_id ORDER BY ingest_date) AS prev_postcode
    FROM {{ ref('stg_customers') }}
    WHERE ingest_date <= CAST('{{ var("run_date", "2026-04-02") }}' AS DATE)
),
effective_dates AS (
    SELECT
        customer_id,
        full_name,
        tariff_plan,
        postcode,
        ingest_date,
        MAX(
            CASE
                WHEN prev_tariff IS NULL
                  OR tariff_plan IS DISTINCT FROM prev_tariff
                  OR postcode IS DISTINCT FROM prev_postcode
                THEN CAST(ingest_date AS TIMESTAMP)
            END
        ) OVER (
            PARTITION BY customer_id
            ORDER BY ingest_date
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS last_changed_at
    FROM change_history
)
SELECT
    customer_id,
    full_name,
    tariff_plan,
    postcode,
    last_changed_at
FROM effective_dates
WHERE ingest_date = CAST('{{ var("run_date", "2026-04-02") }}' AS DATE)
