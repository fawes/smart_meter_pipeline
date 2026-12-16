import duckdb

con = duckdb.connect("warehouse.duckdb", read_only=True)

with open("03_analytics_queries.sql", "r", encoding="utf-8") as f:
    sql_script = f.read()

# Split statements cleanly and run each non-empty query
queries = [q.strip() for q in sql_script.split(";") if q.strip()]

titles = [
    "QUERY 1: Daily Consumption by Region & Tariff Plan (Star Schema + SCD2 + Stub Healing)",
    "QUERY 2: Intra-Day Running Cumulative kWh per Meter (Window Frame)",
    "QUERY 3: Top Meter per Region on Each Day (DENSE_RANK)",
    "QUERY 4: End-to-End Reconciliation Audit (Bronze -> Silver + Quarantine -> Gold)",
]

for title, query in zip(titles, queries):
    print(f"\n=== {title} ===")
    print(con.execute(query).fetchdf().to_string(index=False))

con.close()