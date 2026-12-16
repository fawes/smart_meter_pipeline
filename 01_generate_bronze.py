import os
import duckdb

os.makedirs("data/bronze", exist_ok=True)
con = duckdb.connect("warehouse.duckdb")

# 1. Bronze Customers (CRM feed across Day 1 and Day 2)
con.execute("""
CREATE OR REPLACE TABLE bronze_customers AS
SELECT * FROM (VALUES
    ('2026-04-01', 'ACC-101', 'Alice Smith',   'Standard', 'B1 1AA'),
    ('2026-04-01', 'ACC-102', 'Bob Patel',     'Economy7', 'E1 6AN'),
    ('2026-04-01', 'ACC-103', 'Charlie Jones', 'Standard', 'M1 1AE'),
    -- Day 2: ACC-101 switches tariff (SCD Type 2), ACC-104 is a new customer
    ('2026-04-02', 'ACC-101', 'Alice Smith',   'EV_Night', 'B1 1AA'),
    ('2026-04-02', 'ACC-102', 'Bob Patel',     'Economy7', 'E1 6AN'),
    ('2026-04-02', 'ACC-103', 'Charlie Jones', 'Standard', 'M1 1AE'),
    ('2026-04-02', 'ACC-104', 'Diana Ross',    'EV_Night', 'EH1 1YZ')
) AS t(ingest_date, customer_id, full_name, tariff_plan, postcode);
""")

# 2. Bronze Meters (Field Ops feed: M-99 is missing on Day 1 -> Late-Arriving Dimension)
con.execute("""
CREATE OR REPLACE TABLE bronze_meters AS
SELECT * FROM (VALUES
    ('2026-04-01', 'M-01', 'ACC-101', 'Midlands'),
    ('2026-04-01', 'M-02', 'ACC-102', 'London'),
    ('2026-04-01', 'M-03', 'ACC-103', 'North'),
    -- Day 2: Field Ops finally syncs M-99's registration
    ('2026-04-02', 'M-01', 'ACC-101', 'Midlands'),
    ('2026-04-02', 'M-02', 'ACC-102', 'London'),
    ('2026-04-02', 'M-03', 'ACC-103', 'North'),
    ('2026-04-02', 'M-99', 'ACC-104', 'Scotland')
) AS t(ingest_date, meter_id, customer_id, region);
""")

# 3. Bronze IoT Readings (with duplicate, negative glitch, unknown M-99, and late arrival)
con.execute("""
CREATE OR REPLACE TABLE bronze_readings AS
SELECT * FROM (VALUES
    -- Day 1 normal readings (cumulative odometer)
    ('2026-04-01', 'M-01', TIMESTAMP '2026-04-01 08:00:00', 100.0, TIMESTAMP '2026-04-01 08:01:00'),
    ('2026-04-01', 'M-01', TIMESTAMP '2026-04-01 08:30:00', 102.5, TIMESTAMP '2026-04-01 08:31:00'),
    -- Bug 1: Duplicate retry packet for M-01 at 08:30
    ('2026-04-01', 'M-01', TIMESTAMP '2026-04-01 08:30:00', 102.5, TIMESTAMP '2026-04-01 08:35:00'),
    ('2026-04-01', 'M-01', TIMESTAMP '2026-04-01 09:00:00', 106.0, TIMESTAMP '2026-04-01 09:01:00'),

    -- Bug 2: M-02 has a corrupt negative odometer jump at 08:30 -> Quarantine
    ('2026-04-01', 'M-02', TIMESTAMP '2026-04-01 08:00:00', 500.0, TIMESTAMP '2026-04-01 08:01:00'),
    ('2026-04-01', 'M-02', TIMESTAMP '2026-04-01 08:30:00', 495.0, TIMESTAMP '2026-04-01 08:31:00'),
    ('2026-04-01', 'M-02', TIMESTAMP '2026-04-01 09:00:00', 504.0, TIMESTAMP '2026-04-01 09:01:00'),

    -- Bug 3: Brand-new meter M-99 sends readings on Day 1 BEFORE Field Ops registers it
    ('2026-04-01', 'M-99', TIMESTAMP '2026-04-01 08:00:00', 10.0,  TIMESTAMP '2026-04-01 08:01:00'),
    ('2026-04-01', 'M-99', TIMESTAMP '2026-04-01 08:30:00', 13.2,  TIMESTAMP '2026-04-01 08:31:00'),

    -- Day 2 readings + Bug 4: Late-arriving Day 1 reading from M-03 (offline cell signal)
    ('2026-04-02', 'M-03', TIMESTAMP '2026-04-01 23:30:00', 250.0, TIMESTAMP '2026-04-02 06:00:00'),
    ('2026-04-02', 'M-01', TIMESTAMP '2026-04-02 08:00:00', 120.0, TIMESTAMP '2026-04-02 08:01:00'),
    ('2026-04-02', 'M-01', TIMESTAMP '2026-04-02 08:30:00', 124.5, TIMESTAMP '2026-04-02 08:31:00'),
    ('2026-04-02', 'M-99', TIMESTAMP '2026-04-02 08:00:00', 25.0,  TIMESTAMP '2026-04-02 08:01:00'),
    ('2026-04-02', 'M-99', TIMESTAMP '2026-04-02 08:30:00', 29.0,  TIMESTAMP '2026-04-02 08:31:00')
) AS t(ingest_date, meter_id, reading_ts, cumulative_register_kwh, ingested_at);
""")

# Export Bronze tables to Parquet (simulating raw S3 / ADLS landing files)
con.execute("COPY bronze_customers TO 'data/bronze/customers.parquet' (FORMAT PARQUET);")
con.execute("COPY bronze_meters    TO 'data/bronze/meters.parquet'    (FORMAT PARQUET);")
con.execute("COPY bronze_readings  TO 'data/bronze/readings.parquet'  (FORMAT PARQUET);")

print("Bronze Parquet files created successfully:")
for tbl in ["bronze_customers", "bronze_meters", "bronze_readings"]:
    count = con.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0]
    print(f"  - {tbl}: {count} rows")

con.close()