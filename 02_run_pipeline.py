import duckdb

con = duckdb.connect("warehouse.duckdb")


def init_warehouse(con: duckdb.DuckDBPyConnection) -> None:
    """Create Silver, Quarantine, and Gold Star Schema tables if they do not exist."""
    con.execute("""
    CREATE TABLE IF NOT EXISTS silver_meter_readings (
        ingest_date             VARCHAR,
        meter_id                VARCHAR,
        reading_ts              TIMESTAMP,
        reading_date            DATE,
        cumulative_register_kwh DOUBLE,
        prev_register_kwh       DOUBLE,
        kwh_consumed            DOUBLE,
        quality_flag            VARCHAR,
        ingested_at             TIMESTAMP
    );

    CREATE TABLE IF NOT EXISTS quarantine_meter_readings (
        ingest_date             VARCHAR,
        meter_id                VARCHAR,
        reading_ts              TIMESTAMP,
        cumulative_register_kwh DOUBLE,
        prev_register_kwh       DOUBLE,
        kwh_consumed            DOUBLE,
        quarantine_reason       VARCHAR,
        ingested_at             TIMESTAMP
    );

    CREATE SEQUENCE IF NOT EXISTS seq_customer_sk START 1001;
    CREATE TABLE IF NOT EXISTS dim_customer (
        customer_sk INTEGER DEFAULT nextval('seq_customer_sk'),
        customer_id VARCHAR,
        full_name   VARCHAR,
        tariff_plan VARCHAR,
        postcode    VARCHAR,
        valid_from  DATE,
        valid_to    DATE,
        is_current  BOOLEAN
    );

    -- Kimball -1 Unknown Member row so INNER JOINs never drop unlinked facts
    INSERT INTO dim_customer (customer_sk, customer_id, full_name, tariff_plan, postcode, valid_from, valid_to, is_current)
    SELECT -1, 'UNKNOWN', 'Unknown Customer', 'UNKNOWN', 'UNKNOWN', DATE '1900-01-01', NULL, TRUE
    WHERE NOT EXISTS (SELECT 1 FROM dim_customer WHERE customer_sk = -1);

    CREATE SEQUENCE IF NOT EXISTS seq_meter_sk START 5001;
    CREATE TABLE IF NOT EXISTS dim_meter (
        meter_sk     INTEGER DEFAULT nextval('seq_meter_sk'),
        meter_id     VARCHAR,
        customer_id  VARCHAR,
        region       VARCHAR,
        is_inferred  BOOLEAN,
        updated_date DATE
    );

    CREATE TABLE IF NOT EXISTS dim_date (
        date_sk     INTEGER,
        full_date   DATE,
        day_name    VARCHAR,
        is_weekend  BOOLEAN
    );

    CREATE TABLE IF NOT EXISTS fact_meter_readings (
        meter_sk     INTEGER,
        customer_sk  INTEGER,
        date_sk      INTEGER,
        reading_ts   TIMESTAMP,
        reading_date DATE,
        kwh_consumed DOUBLE
    );
    """)


def run_daily_pipeline(con: duckdb.DuckDBPyConnection, run_date: str) -> None:
    """Idempotent daily Bronze -> Silver -> Gold pipeline for a parameterized run_date."""
    print(f"\n=== Running pipeline for run_date = {run_date} ===")

    # -------------------------------------------------------------------------
    # 1. SILVER LAYER: Deduplicate (ROW_NUMBER), Compute Delta (LAG), Quarantine
    # -------------------------------------------------------------------------
    con.execute("BEGIN TRANSACTION;")
    con.execute("DELETE FROM silver_meter_readings WHERE ingest_date = ?;", [run_date])
    con.execute("DELETE FROM quarantine_meter_readings WHERE ingest_date = ?;", [run_date])

    con.execute("""
    CREATE OR REPLACE TEMP TABLE stg_evaluated_readings AS
    WITH deduped_batch AS (
        SELECT
            ingest_date,
            meter_id,
            reading_ts,
            CAST(reading_ts AS DATE) AS reading_date,
            cumulative_register_kwh,
            ingested_at,
            ROW_NUMBER() OVER (
                PARTITION BY meter_id, reading_ts
                ORDER BY ingested_at DESC
            ) AS rn
        FROM read_parquet('data/bronze/readings.parquet')
        WHERE ingest_date = ?
    ),
    clean_batch AS (
        SELECT
            ingest_date,
            meter_id,
            reading_ts,
            reading_date,
            cumulative_register_kwh,
            ingested_at,
            TRUE AS is_current_batch
        FROM deduped_batch
        WHERE rn = 1
    ),
    -- Grab the latest valid reading per meter from earlier runs so cross-day LAG works
    prior_latest AS (
        SELECT
            ingest_date,
            meter_id,
            reading_ts,
            reading_date,
            cumulative_register_kwh,
            ingested_at,
            FALSE AS is_current_batch
        FROM (
            SELECT
                *,
                ROW_NUMBER() OVER (PARTITION BY meter_id ORDER BY reading_ts DESC) AS rnk
            FROM silver_meter_readings
            WHERE ingest_date < ?
        )
        WHERE rnk = 1
    ),
    combined AS (
        SELECT * FROM clean_batch
        UNION ALL
        SELECT * FROM prior_latest
    ),
    with_delta AS (
        SELECT
            ingest_date,
            meter_id,
            reading_ts,
            reading_date,
            cumulative_register_kwh,
            LAG(cumulative_register_kwh) OVER (
                PARTITION BY meter_id
                ORDER BY reading_ts ASC
            ) AS prev_register_kwh,
            ingested_at,
            is_current_batch
        FROM combined
    )
    SELECT
        ingest_date,
        meter_id,
        reading_ts,
        reading_date,
        cumulative_register_kwh,
        prev_register_kwh,
        COALESCE(cumulative_register_kwh - prev_register_kwh, 0.0) AS kwh_consumed,
        CASE
            WHEN prev_register_kwh IS NULL THEN 'FIRST_READING'
            WHEN cumulative_register_kwh - prev_register_kwh < 0 THEN 'NEGATIVE_JUMP'
            ELSE 'VALID'
        END AS quality_flag,
        ingested_at
    FROM with_delta
    WHERE is_current_batch = TRUE;
    """, [run_date, run_date])

    # Route valid rows to Silver
    con.execute("""
    INSERT INTO silver_meter_readings
    SELECT
        ingest_date, meter_id, reading_ts, reading_date,
        cumulative_register_kwh, prev_register_kwh, kwh_consumed, quality_flag, ingested_at
    FROM stg_evaluated_readings
    WHERE quality_flag IN ('VALID', 'FIRST_READING');
    """)

    # Route corrupt negative jumps to Quarantine (DLQ)
    con.execute("""
    INSERT INTO quarantine_meter_readings
    SELECT
        ingest_date, meter_id, reading_ts,
        cumulative_register_kwh, prev_register_kwh, kwh_consumed,
        'Negative odometer delta detected' AS quarantine_reason,
        ingested_at
    FROM stg_evaluated_readings
    WHERE quality_flag = 'NEGATIVE_JUMP';
    """)
    con.execute("COMMIT;")

    # -------------------------------------------------------------------------
    # 2. GOLD DIMENSIONS FIRST: dim_customer (SCD2), dim_meter (Stub Healing), dim_date
    # -------------------------------------------------------------------------
    con.execute("BEGIN TRANSACTION;")

    # 2a. dim_customer SCD Type 2 (Expire changed rows + Insert new/changed active rows)
    con.execute("""
    CREATE OR REPLACE TEMP TABLE stg_customers AS
    SELECT customer_id, full_name, tariff_plan, postcode
    FROM read_parquet('data/bronze/customers.parquet')
    WHERE ingest_date = ?;
    """, [run_date])

    con.execute("""
    UPDATE dim_customer AS target
    SET
        valid_to   = CAST(? AS DATE),
        is_current = FALSE
    FROM stg_customers AS src
    WHERE target.customer_id = src.customer_id
      AND target.is_current  = TRUE
      AND target.customer_sk <> -1
      AND (
          target.tariff_plan IS DISTINCT FROM src.tariff_plan
          OR target.postcode IS DISTINCT FROM src.postcode
      );
    """, [run_date])

    con.execute("""
    INSERT INTO dim_customer (customer_id, full_name, tariff_plan, postcode, valid_from, valid_to, is_current)
    SELECT
        src.customer_id,
        src.full_name,
        src.tariff_plan,
        src.postcode,
        CAST(? AS DATE) AS valid_from,
        NULL            AS valid_to,
        TRUE            AS is_current
    FROM stg_customers AS src
    LEFT JOIN dim_customer AS target
           ON src.customer_id = target.customer_id
          AND target.is_current = TRUE
    WHERE target.customer_id IS NULL;
    """, [run_date])

    # 2b. dim_meter: Update existing / heal inferred stub rows in place, then insert brand-new meters
    con.execute("""
    CREATE OR REPLACE TEMP TABLE stg_meters AS
    SELECT meter_id, customer_id, region
    FROM read_parquet('data/bronze/meters.parquet')
    WHERE ingest_date = ?;
    """, [run_date])

    con.execute("""
    UPDATE dim_meter AS target
    SET
        customer_id  = src.customer_id,
        region       = src.region,
        is_inferred  = FALSE,
        updated_date = CAST(? AS DATE)
    FROM stg_meters AS src
    WHERE target.meter_id = src.meter_id
      AND (
          target.is_inferred = TRUE
          OR target.customer_id IS DISTINCT FROM src.customer_id
          OR target.region IS DISTINCT FROM src.region
      );
    """, [run_date])

    con.execute("""
    INSERT INTO dim_meter (meter_id, customer_id, region, is_inferred, updated_date)
    SELECT
        src.meter_id,
        src.customer_id,
        src.region,
        FALSE           AS is_inferred,
        CAST(? AS DATE) AS updated_date
    FROM stg_meters AS src
    LEFT JOIN dim_meter AS target
           ON src.meter_id = target.meter_id
    WHERE target.meter_id IS NULL;
    """, [run_date])

    # 2c. Late-Arriving Dimension check: create Inferred Stub Rows for unknown meters in Silver
    con.execute("""
    INSERT INTO dim_meter (meter_id, customer_id, region, is_inferred, updated_date)
    SELECT DISTINCT
        s.meter_id,
        'UNKNOWN'       AS customer_id,
        'UNKNOWN'       AS region,
        TRUE            AS is_inferred,
        CAST(? AS DATE) AS updated_date
    FROM silver_meter_readings AS s
    LEFT JOIN dim_meter AS d
           ON s.meter_id = d.meter_id
    WHERE s.ingest_date = ?
      AND d.meter_id IS NULL;
    """, [run_date, run_date])

    # 2d. dim_date: populate any missing event dates
    con.execute("""
    INSERT INTO dim_date (date_sk, full_date, day_name, is_weekend)
    SELECT DISTINCT
        CAST(strftime(s.reading_date, '%Y%m%d') AS INTEGER) AS date_sk,
        s.reading_date AS full_date,
        dayname(s.reading_date) AS day_name,
        dayofweek(s.reading_date) IN (0, 6) AS is_weekend
    FROM silver_meter_readings AS s
    LEFT JOIN dim_date AS d
           ON s.reading_date = d.full_date
    WHERE s.ingest_date = ?
      AND d.full_date IS NULL;
    """, [run_date])

    con.execute("COMMIT;")

    # -------------------------------------------------------------------------
    # 3. GOLD FACTS SECOND: Surrogate Key Lookup + Idempotent Upsert
    # -------------------------------------------------------------------------
    con.execute("BEGIN TRANSACTION;")

    con.execute("""
    CREATE OR REPLACE TEMP TABLE stg_fact_ready AS
    SELECT
        m.meter_sk,
        COALESCE(c.customer_sk, -1) AS customer_sk,
        d.date_sk,
        s.reading_ts,
        s.reading_date,
        s.kwh_consumed
    FROM silver_meter_readings AS s
    INNER JOIN dim_meter AS m
            ON s.meter_id = m.meter_id
    LEFT JOIN dim_customer AS c
           ON m.customer_id = c.customer_id
          AND c.is_current = TRUE
    INNER JOIN dim_date AS d
            ON s.reading_date = d.full_date
    WHERE s.ingest_date = ?;
    """, [run_date])

    con.execute("""
    DELETE FROM fact_meter_readings AS f
    USING stg_fact_ready AS s
    WHERE f.meter_sk = s.meter_sk
      AND f.reading_ts = s.reading_ts;
    """)

    con.execute("""
    INSERT INTO fact_meter_readings
    SELECT * FROM stg_fact_ready;
    """)

    con.execute("COMMIT;")


if __name__ == "__main__":
    init_warehouse(con)

    # Run Day 1 and Day 2
    run_daily_pipeline(con, "2026-04-01")
    run_daily_pipeline(con, "2026-04-02")

    # Idempotency Test: Re-run Day 2 again and verify row counts stay identical!
    before_count = con.execute("SELECT COUNT(*) FROM fact_meter_readings").fetchone()[0]
    run_daily_pipeline(con, "2026-04-02")
    after_count = con.execute("SELECT COUNT(*) FROM fact_meter_readings").fetchone()[0]
    assert before_count == after_count, f"Idempotency failed: {before_count} != {after_count}"
    print(f"\n[PASS] Idempotency verified: fact_meter_readings has {after_count} rows before & after retry.")

    print("\n--- dim_customer (SCD Type 2 History) ---")
    print(con.execute("SELECT * FROM dim_customer ORDER BY customer_sk").fetchdf())

    print("\n--- dim_meter (Notice M-99 healed from UNKNOWN -> Scotland!) ---")
    print(con.execute("SELECT * FROM dim_meter ORDER BY meter_sk").fetchdf())

    print("\n--- quarantine_meter_readings (DLQ) ---")
    print(con.execute("SELECT meter_id, reading_ts, prev_register_kwh, cumulative_register_kwh, kwh_consumed, quarantine_reason FROM quarantine_meter_readings").fetchdf())

    con.close()