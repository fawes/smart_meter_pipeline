-- ============================================================================
-- QUERY 1: Daily Consumption by Region & Tariff Plan (Star Schema + SCD Type 2)
-- Proves:
--   1. Alice Smith (ACC-101) is billed under 'Standard' on Apr 1 and 'EV_Night' on Apr 2.
--   2. Brand-new meter M-99's Apr 1 usage (3.2 kWh) automatically reports under 'Scotland'
--      after dim_meter stub healing, while Kimball's -1 row prevents INNER JOIN row loss.
--   3. M-03's late-arriving Apr 1 23:30 reading lands on 2026-04-01 (Event Time).
-- ============================================================================
SELECT
    d.full_date      AS reading_date,
    d.day_name,
    m.region,
    c.tariff_plan,
    COUNT(*)         AS interval_count,
    ROUND(SUM(f.kwh_consumed), 2) AS total_kwh
FROM fact_meter_readings AS f
INNER JOIN dim_date AS d
        ON f.date_sk = d.date_sk
INNER JOIN dim_meter AS m
        ON f.meter_sk = m.meter_sk
INNER JOIN dim_customer AS c
        ON f.customer_sk = c.customer_sk
GROUP BY d.full_date, d.day_name, m.region, c.tariff_plan
ORDER BY d.full_date, m.region, c.tariff_plan;


-- ============================================================================
-- QUERY 2: Intra-Day Running Cumulative kWh per Meter (Window Frame)
-- ============================================================================
SELECT
    m.meter_id,
    m.region,
    f.reading_ts,
    f.kwh_consumed,
    ROUND(
        SUM(f.kwh_consumed) OVER (
            PARTITION BY m.meter_id, f.reading_date
            ORDER BY f.reading_ts
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ), 2
    ) AS daily_running_kwh
FROM fact_meter_readings AS f
INNER JOIN dim_meter AS m
        ON f.meter_sk = m.meter_sk
ORDER BY m.meter_id, f.reading_ts;


-- ============================================================================
-- QUERY 3: Top Meter per Region on Each Day (Aggregate First + DENSE_RANK)
-- ============================================================================
WITH daily_meter_totals AS (
    SELECT
        f.reading_date,
        m.region,
        m.meter_id,
        ROUND(SUM(f.kwh_consumed), 2) AS daily_kwh
    FROM fact_meter_readings AS f
    INNER JOIN dim_meter AS m
            ON f.meter_sk = m.meter_sk
    GROUP BY f.reading_date, m.region, m.meter_id
),
ranked_meters AS (
    SELECT
        reading_date,
        region,
        meter_id,
        daily_kwh,
        DENSE_RANK() OVER (
            PARTITION BY reading_date, region
            ORDER BY daily_kwh DESC
        ) AS rnk
    FROM daily_meter_totals
)
SELECT reading_date, region, meter_id, daily_kwh, rnk
FROM ranked_meters
WHERE rnk = 1
ORDER BY reading_date, region;


-- ============================================================================
-- QUERY 4: End-to-End Reconciliation Audit (Bronze -> Silver + Quarantine -> Gold)
-- ============================================================================
SELECT
    (SELECT COUNT(*) FROM read_parquet('data/bronze/readings.parquet')) AS bronze_raw_rows,
    (SELECT COUNT(*) FROM silver_meter_readings)                        AS silver_clean_rows,
    (SELECT COUNT(*) FROM quarantine_meter_readings)                    AS quarantined_rows,
    (SELECT COUNT(*) FROM fact_meter_readings)                          AS gold_fact_rows;