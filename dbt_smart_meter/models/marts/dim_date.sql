SELECT DISTINCT
    CAST(strftime(reading_date, '%Y%m%d') AS INTEGER) AS date_sk,
    reading_date                                      AS full_date,
    dayname(reading_date)                             AS day_name,
    dayofweek(reading_date) IN (0, 6)                 AS is_weekend
FROM {{ ref('silver_meter_readings') }}
