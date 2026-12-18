SELECT
    '-1'                            AS customer_sk,
    'UNKNOWN'                       AS customer_id,
    'Unknown Customer'              AS full_name,
    'UNKNOWN'                       AS tariff_plan,
    'UNKNOWN'                       AS postcode,
    TIMESTAMP '1900-01-01 00:00:00' AS valid_from,
    CAST(NULL AS TIMESTAMP)         AS valid_to,
    TRUE                            AS is_current

UNION ALL

SELECT
    md5(customer_id || '|' || CAST(dbt_valid_from AS VARCHAR)) AS customer_sk,
    customer_id,
    full_name,
    tariff_plan,
    postcode,
    dbt_valid_from       AS valid_from,
    dbt_valid_to         AS valid_to,
    dbt_valid_to IS NULL AS is_current
FROM {{ ref('snap_customers') }}
